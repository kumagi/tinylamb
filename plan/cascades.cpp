/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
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
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::cascades {
using namespace rule_detail;
namespace rule_detail {

// Practical ceiling for join enumeration. A connected group emits only
// csg-cmp pairs (both sides induced-connected, cut crossed by a conjunct)
// and does so once per group. A disconnected group still walks 2^(n-1)
// bipartitions. Beyond this limit enumeration is skipped and the
// connected-split order built during Memo::Build is the plan.
constexpr size_t kMaxJoinEnumerationRelations = 16;

namespace {
bool SameColumnReference(const ColumnName& left, const ColumnName& right) {
  if (left.schema.empty() || right.schema.empty()) {
    return left.schema.empty() && right.schema.empty() &&
           IdentifierEquals(left.name, right.name);
  }
  return IdentifierEquals(left.schema, right.schema) &&
         IdentifierEquals(left.name, right.name);
}
}  // namespace

// LogicalProperties matchers (IsUniqueOn / IsNotNull / AreEqual) and the
// exact `unordered_set<std::string>::contains` probes in the join rules
// accept BOTH spellings of a column -- the qualified "schema.name" and
// the bare "name" -- so rule-side sets keep both forms. A schema-less
// ColumnName has ToString() == name; the second insert would be a
// duplicate lookup, so only the bare name goes in.
void InsertColumnMatcherNames(std::unordered_set<std::string>& out,
                              const ColumnName& col) {
  if (col.schema.empty()) {
    out.insert(col.name);
    return;
  }
  out.insert(col.ToString());
  out.insert(col.name);
}

namespace {
std::vector<std::string> Normalize(std::vector<std::string> relations) {
  std::ranges::sort(relations);
  const auto [first, last] = std::ranges::unique(relations);
  relations.erase(first, last);
  return relations;
}
}  // namespace

// D5 (docs/design.md) "derived group: fingerprintで識別する": a derived
// group's tag must identify the MEANING of the expressions registered under
// it, not a count.  Two different target lists (different columns, order or
// literals) must never collide into one derived group, and identical ones
// must always reuse it.  Counts and fixed strings are insufficient; hash the
// textual form of every target.
// Content-addressed child identity for derived-group tags (D1: one group,
// one meaning). Without it two nodes with the same target list can share a
// derived group even though their children carry different rows.
namespace {
std::string ChildGroupIdsFingerprint(const std::vector<GroupId>& children) {
  std::string out;
  out.reserve(children.size() * 21);
  for (GroupId child : children) {
    AppendInteger(out, child);
    out.push_back(',');
  }
  out.push_back('|');
  return out;
}
}  // namespace

std::string TargetListFingerprint(const std::vector<NamedExpression>& targets) {
  std::string out;
  out.reserve(targets.size() * 32);
  // Length-prefix each component: quoted identifiers / string literals can
  // contain '=' or '|', so raw concatenation can collide two distinct
  // target lists into one derived-group tag.
  for (const NamedExpression& target : targets) {
    const std::string expression =
        target.expression ? target.expression->ToString() : "<null>";
    AppendInteger(out, target.name.size());
    out.push_back(':');
    out += target.name;
    AppendInteger(out, expression.size());
    out.push_back(':');
    out += expression;
  }
  return out;
}

// Identity fragment for derived-group tags (D1: one group, one meaning).
// A tag that names only the rule and a predicate/limit lets two rewrites of
// DIFFERENT input groups over the same relation set -- e.g. the two branches
// or_to_union builds over one shared input -- land in one derived group,
// whose alternatives then mean different row sets; the cost model picks one
// for both consumers and a whole partition silently vanishes. Every tag below
// therefore carries the child group ids it is derived from.
std::string GroupIdsTag(std::initializer_list<GroupId> ids) {
  std::string out = "@";
  out.reserve(1 + (ids.size() * 21));
  for (const GroupId id : ids) {
    AppendInteger(out, id);
    out.push_back(',');
  }
  return out;
}

std::string GroupIdsTag(const std::vector<GroupId>& ids) {
  std::string out = "@";
  out.reserve(1 + (ids.size() * 21));
  for (const GroupId id : ids) {
    AppendInteger(out, id);
    out.push_back(',');
  }
  return out;
}

std::string PredicateTag(const std::optional<Expression>& predicate) {
  return predicate && *predicate ? (*predicate)->ToString()
                                 : std::string("<none>");
}

std::shared_ptr<AggregateExpression> CloneAggregate(
    const AggregateExpression& source, bool distinct) {
  auto copy = std::make_shared<AggregateExpression>(source.GetType(),
                                                    source.Child(), distinct);
  copy->SetNullHandling(source.GetNullHandling());
  if (source.Having() != AggregateHavingModifier::kNone) {
    copy->SetHaving(source.Having(), source.HavingCondition());
  }
  copy->SetInnerOrderBy(source.InnerOrderBy());
  copy->SetInnerLimit(source.InnerLimit());
  copy->SetSecondaryArg(source.SecondaryArg());
  copy->SetTrailingArgs(source.TrailingArgs());
  if (source.HasWhereFilter()) {
    copy->SetWhereFilter(source.WhereFilter());
  }
  copy->SetArrayElementSqlType(source.ArrayElementSqlType());
  copy->SetInnerGroupBy(source.InnerGroupBy());
  return copy;
}

namespace {
std::vector<std::string> UnionRelations(const std::vector<std::string>& left,
                                        const std::vector<std::string>& right) {
  std::vector<std::string> result;
  std::ranges::set_union(left, right, std::back_inserter(result));
  return result;
}
}  // namespace

// True when the expression tree carries a window-function call (never
// descending into subquery boundaries). Guards window-eliminating rewrites:
// bypassing a Window node whose results are still referenced would orphan
// `$win` output columns (or evaluate raw calls row-at-a-time, which the
// evaluator rejects).
bool TreeContainsWindowCall(const Expression& expression) {
  if (!expression) {
    return false;
  }
  std::vector<Expression> stack{expression};
  while (!stack.empty()) {
    Expression current = std::move(stack.back());
    stack.pop_back();
    if (!current) {
      continue;
    }
    if (current->Type() == TypeTag::kWindowFunctionExp) {
      return true;
    }
    if (current->Type() == TypeTag::kQueryExp) {
      continue;
    }
    for (const Expression& child : ExpressionChildren(current)) {
      if (child) {
        stack.push_back(child);
      }
    }
  }
  return false;
}

// Canonical conjunct form: split, sort by printed representation, drop
// duplicates, recombine. Fingerprint stability for payload-bearing
// expressions depends on this.
//
// Detects a provably-empty conjunction: two constraints on the same column
// that no row can satisfy together. Patterns handled:
//   1. col = const AND col IS NULL  (equality contradicts NULL test)
//   2. col > const AND col IS NULL  (range contradicts NULL test)
//   3. col < const AND col IS NULL  (range contradicts NULL test)
//   4. col >= const AND col IS NULL (range contradicts NULL test)
//   5. col <= const AND col IS NULL (range contradicts NULL test)
//   6. col != const AND col = const (equality contradiction)
//   7. col > A AND col < B where A >= B (empty range)
//   8. col < A AND col > B where B >= A (empty range)
//   9. col IS TRUE AND col IS FALSE (a value cannot be both)
// Range reasoning is performed in the constants' own signedness domain;
// a mixed signed/unsigned pair is left to the executor, whose comparison
// is the only authority on whether the operands intersect.
namespace {
template <typename T>
bool EmptyRangeOrEqualityContradiction(BinaryOperation oi, T a,
                                       BinaryOperation oj, T b) {
  if ((oi == BinaryOperation::kGreaterThan ||
       oi == BinaryOperation::kGreaterThanEquals) &&
      (oj == BinaryOperation::kLessThan ||
       oj == BinaryOperation::kLessThanEquals)) {
    if (a > b || (a == b && (oi == BinaryOperation::kGreaterThan ||
                             oj == BinaryOperation::kLessThan))) {
      return true;
    }
  }
  if ((oi == BinaryOperation::kLessThan ||
       oi == BinaryOperation::kLessThanEquals) &&
      (oj == BinaryOperation::kGreaterThan ||
       oj == BinaryOperation::kGreaterThanEquals)) {
    if (b > a || (b == a && (oj == BinaryOperation::kGreaterThan ||
                             oi == BinaryOperation::kLessThan))) {
      return true;
    }
  }
  if (oi == BinaryOperation::kEquals && oj == BinaryOperation::kEquals &&
      a != b) {
    return true;
  }
  if ((oi == BinaryOperation::kNotEquals && oj == BinaryOperation::kEquals &&
       a == b) ||
      (oj == BinaryOperation::kNotEquals && oi == BinaryOperation::kEquals &&
       a == b)) {
    return true;
  }
  return false;
}
}  // namespace

namespace {
bool ConjunctionIsContradictory(const std::vector<Expression>& conjuncts) {
  struct ColPred {
    std::string col_name;
    BinaryOperation op{};
    Value val;
    bool is_null_test{false};
    bool is_null_positive{false};   // true = IS NULL, false = IS NOT NULL
    bool is_bool_test{false};       // IS TRUE / IS FALSE
    bool is_true_assertion{false};  // true = IS TRUE, false = IS FALSE
  };
  std::vector<ColPred> preds;
  preds.reserve(conjuncts.size());
  for (const auto& c : conjuncts) {
    if (!c) {
      continue;
    }
    if (c->Type() == TypeTag::kUnaryExp) {
      const auto& unary = c->AsUnaryExpression();
      if ((unary.Op() == UnaryOperation::kIsNull ||
           unary.Op() == UnaryOperation::kIsNotNull) &&
          unary.Child()->Type() == TypeTag::kColumnValue) {
        ColPred p;
        // Qualified name: t1.id and t2.id are different columns.
        p.col_name = unary.Child()->AsColumnValue().GetColumnName().ToString();
        p.is_null_test = true;
        p.is_null_positive = (unary.Op() == UnaryOperation::kIsNull);
        preds.push_back(std::move(p));
      } else if ((unary.Op() == UnaryOperation::kIsTrue ||
                  unary.Op() == UnaryOperation::kIsFalse) &&
                 unary.Child()->Type() == TypeTag::kColumnValue) {
        ColPred p;
        p.col_name = unary.Child()->AsColumnValue().GetColumnName().ToString();
        p.is_bool_test = true;
        p.is_true_assertion = (unary.Op() == UnaryOperation::kIsTrue);
        preds.push_back(std::move(p));
      }
    } else if (c->Type() == TypeTag::kBinaryExp && !ContainsParameterSlot(c)) {
      const auto& bin = c->AsBinaryExpression();
      if (bin.Left()->Type() == TypeTag::kColumnValue &&
          bin.Right()->Type() == TypeTag::kConstantValue) {
        ColPred p;
        p.col_name = bin.Left()->AsColumnValue().GetColumnName().ToString();
        p.op = bin.Op();
        p.val = bin.Right()->AsConstantValue().GetValue();
        preds.push_back(std::move(p));
      } else if (bin.Left()->Type() == TypeTag::kConstantValue &&
                 bin.Right()->Type() == TypeTag::kColumnValue) {
        ColPred p;
        p.col_name = bin.Right()->AsColumnValue().GetColumnName().ToString();
        p.val = bin.Left()->AsConstantValue().GetValue();
        switch (bin.Op()) {
          case BinaryOperation::kLessThan:
            p.op = BinaryOperation::kGreaterThan;
            break;
          case BinaryOperation::kGreaterThan:
            p.op = BinaryOperation::kLessThan;
            break;
          case BinaryOperation::kLessThanEquals:
            p.op = BinaryOperation::kGreaterThanEquals;
            break;
          case BinaryOperation::kGreaterThanEquals:
            p.op = BinaryOperation::kLessThanEquals;
            break;
          default:
            p.op = bin.Op();
            break;
        }
        preds.push_back(std::move(p));
      }
    }
  }
  // `col = NULL` is UNKNOWN, not FALSE: treating it as a proven contradiction
  // is semantically wrong (e.g. under OR/NOT or in an ON clause). The
  // existing equality/null pair checks already handle the true contradictions.
  for (size_t i = 0; i < preds.size(); ++i) {
    for (size_t j = i + 1; j < preds.size(); ++j) {
      if (preds[i].col_name != preds[j].col_name) {
        continue;
      }
      // col IS NULL AND col IS NOT NULL -> a value cannot be both. The pair
      // checks below require a non-null-test operand, so this shape was
      // otherwise unreachable (and fell through the continue at the end).
      if (preds[i].is_null_test && preds[j].is_null_test &&
          preds[i].is_null_positive != preds[j].is_null_positive) {
        return true;
      }
      // col IS TRUE AND col IS FALSE -> a value cannot be both.
      if (preds[i].is_bool_test && preds[j].is_bool_test &&
          preds[i].is_true_assertion != preds[j].is_true_assertion) {
        return true;
      }
      // col = N AND col IS NULL -> contradiction
      if (preds[i].is_null_test && preds[i].is_null_positive &&
          !preds[j].is_null_test && !preds[j].is_bool_test &&
          preds[j].op == BinaryOperation::kEquals && !preds[j].val.IsNull()) {
        return true;
      }
      if (preds[j].is_null_test && preds[j].is_null_positive &&
          !preds[i].is_null_test && !preds[i].is_bool_test &&
          preds[i].op == BinaryOperation::kEquals && !preds[i].val.IsNull()) {
        return true;
      }
      if (preds[i].is_null_test || preds[j].is_null_test ||
          preds[i].is_bool_test || preds[j].is_bool_test) {
        continue;
      }
      // DATE is stored as signed day counts, so the same signed range
      // reasoning applies; DOUBLE uses its own ordered domain.
      if (preds[i].val.type == preds[j].val.type &&
          (preds[i].val.type == ValueType::kInt64 ||
           preds[i].val.type == ValueType::kDate ||
           preds[i].val.type == ValueType::kDouble)) {
        const auto oi = preds[i].op;
        const auto oj = preds[j].op;
        // UINT64 constants share the INT64 storage with an unsigned tag;
        // their bit patterns are NOT ordered like int64_t (UINT64_MAX
        // reads as -1), so a mixed-signedness pair must not feed the
        // signed range reasoning below.
        if (preds[i].val.IsUnsigned() != preds[j].val.IsUnsigned()) {
          continue;
        }
        bool contradiction = false;
        // Without schema types here, an INT64 literal compared against a
        // DOUBLE column loses precision outside [-2^53, 2^53] (for example,
        // 2^53 and 2^53 + 1 both coerce to 2^53 as IEEE-754 double). Skip exact
        // integer contradiction claims outside the lossless double range.
        constexpr int64_t kMaxExactDoubleInt = int64_t{1} << 53;
        constexpr uint64_t kMaxExactDoubleUint = uint64_t{1} << 53;
        if (preds[i].val.type == ValueType::kDouble) {
          contradiction = EmptyRangeOrEqualityContradiction(
              oi, preds[i].val.value.double_value, oj,
              preds[j].val.value.double_value);
        } else if (preds[i].val.IsUnsigned()) {
          const auto ui = static_cast<uint64_t>(preds[i].val.value.int_value);
          const auto uj = static_cast<uint64_t>(preds[j].val.value.int_value);
          if (ui <= kMaxExactDoubleUint && uj <= kMaxExactDoubleUint) {
            contradiction = EmptyRangeOrEqualityContradiction(oi, ui, oj, uj);
          }
        } else {
          const int64_t si = preds[i].val.value.int_value;
          const int64_t sj = preds[j].val.value.int_value;
          const bool safe_int =
              preds[i].val.type == ValueType::kDate ||
              (si >= -kMaxExactDoubleInt && si <= kMaxExactDoubleInt &&
               sj >= -kMaxExactDoubleInt && sj <= kMaxExactDoubleInt);
          if (safe_int) {
            contradiction = EmptyRangeOrEqualityContradiction(oi, si, oj, sj);
          }
        }
        if (contradiction) {
          return true;
        }
      }
    }
  }
  return false;
}
}  // namespace

// True when `expression` evaluates to FALSE (or NULL) for every row: a
// contradictory conjunction, a constant false, or a disjunction whose every
// branch is always false.
namespace {
bool ExpressionIsAlwaysFalse(const Expression& expression) {
  if (!expression || ContainsParameterSlot(expression)) {
    return false;
  }
  if (expression->Type() == TypeTag::kConstantValue) {
    const Value value = expression->AsConstantValue().GetValue();
    return value.IsNull() || !value.Truthy();
  }
  if (expression->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  switch (expression->AsBinaryExpression().Op()) {
    case BinaryOperation::kAnd: {
      const std::vector<Expression> conjuncts = SplitConjuncts(expression);
      if (ConjunctionIsContradictory(conjuncts)) {
        return true;
      }
      return std::ranges::any_of(conjuncts, ExpressionIsAlwaysFalse);
    }
    case BinaryOperation::kOr: {
      const std::vector<Expression> disjuncts =
          relational_detail::SplitDisjuncts(expression);
      return !disjuncts.empty() &&
             std::ranges::all_of(disjuncts, ExpressionIsAlwaysFalse);
    }
    default:
      return false;
  }
}
}  // namespace

// Structural evaluation-cost class used to order conjuncts (lower runs first).
// The point is short-circuit efficiency: a literal comparison on one column is
// an index-friendly, branch-cheap test, while LIKE, function calls and
// subqueries cost far more per row.  The class is purely structural (no
// statistics), so the canonical order stays deterministic and memo fingerprints
// never depend on catalog state; ToString() still breaks ties, which keeps the
// previous alphabetical order inside one class.
namespace {
int ConjunctCostClass(const Expression& conjunct) {
  const auto is_ordered_comparison = [](BinaryOperation op) {
    switch (op) {
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kLessThan:
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThan:
      case BinaryOperation::kGreaterThanEquals:
        return true;
      default:
        return false;
    }
  };
  if (!conjunct) {
    return 4;
  }
  switch (conjunct->Type()) {
    case TypeTag::kConstantValue:
      return 0;
    case TypeTag::kColumnValue:
      return 1;
    case TypeTag::kUnaryExp:
      switch (conjunct->AsUnaryExpression().Op()) {
        case UnaryOperation::kIsNull:
        case UnaryOperation::kIsNotNull:
        case UnaryOperation::kIsTrue:
        case UnaryOperation::kIsNotTrue:
        case UnaryOperation::kIsFalse:
        case UnaryOperation::kIsNotFalse:
          return 2;
        default:
          return 6;
      }
    case TypeTag::kBinaryExp: {
      const BinaryExpression& binary = conjunct->AsBinaryExpression();
      if (binary.Op() == BinaryOperation::kOr) {
        return 7;
      }
      if (binary.Op() == BinaryOperation::kAnd) {
        return 6;
      }
      if (binary.Op() == BinaryOperation::kLike ||
          binary.Op() == BinaryOperation::kNotLike) {
        return 5;
      }
      const bool left_column = binary.Left()->Type() == TypeTag::kColumnValue;
      const bool right_column = binary.Right()->Type() == TypeTag::kColumnValue;
      const bool left_constant =
          binary.Left()->Type() == TypeTag::kConstantValue;
      const bool right_constant =
          binary.Right()->Type() == TypeTag::kConstantValue;
      if ((left_column && right_constant) || (left_constant && right_column)) {
        return is_ordered_comparison(binary.Op()) ? 1 : 3;
      }
      if (left_column && right_column) {
        return is_ordered_comparison(binary.Op()) ? 2 : 4;
      }
      return 4;
    }
    case TypeTag::kInExp:
    case TypeTag::kCastExp:
      return 3;
    case TypeTag::kFunctionCallExp:
      return 5;
    case TypeTag::kCaseExp:
      return 6;
    case TypeTag::kQueryExp:
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
      return 8;
    default:
      return 4;
  }
}
bool SafeToDeduplicateConjunct(  // NOLINT(misc-no-recursion)
    const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kQueryExp ||
      expression->Type() == TypeTag::kAggregateExp) {
    return false;
  }
  if (expression->Type() == TypeTag::kFunctionCallExp &&
      GetFunctionVolatility(
          expression->AsFunctionCallExpression().FuncName()) !=
          Volatility::kImmutable) {
    return false;
  }
  return std::ranges::all_of(ExpressionChildren(expression),
                             SafeToDeduplicateConjunct);
}
}  // namespace

Expression CanonicalizeConjuncts(const Expression& predicate) {
  if (!predicate) {
    return nullptr;
  }
  std::vector<Expression> conjuncts = SplitConjuncts(predicate);
  std::ranges::sort(conjuncts, [](const Expression& a, const Expression& b) {
    const int left = ConjunctCostClass(a);
    const int right = ConjunctCostClass(b);
    if (left != right) {
      return left < right;
    }
    const std::string ia = ExpressionIdentity(a);
    const std::string ib = ExpressionIdentity(b);
    if (ia != ib) {
      return ia < ib;
    }
    return a->ToString() < b->ToString();
  });
  conjuncts.erase(std::ranges::unique(
                      conjuncts,
                      [](const Expression& a, const Expression& b) {
                        return SafeToDeduplicateConjunct(a) &&
                               SafeToDeduplicateConjunct(b) &&
                               ExpressionIdentity(a) == ExpressionIdentity(b);
                      })
                      .begin(),
                  conjuncts.end());
  // Provably-empty predicate: a contradictory conjunction, an always-false
  // conjunct, or a disjunction whose every branch is contradictory.
  if (ConjunctionIsContradictory(conjuncts) ||
      std::ranges::any_of(conjuncts, ExpressionIsAlwaysFalse)) {
    return ConstantValueExp(Value(false));
  }
  return CombineConjuncts(conjuncts);
}

// True when a Selection living in `selection_group` may strengthen the
// shared single-relation scan groups beneath it. Scan-group filters are
// global (D1: every consumer of the group sees the same rows), so only a
// Selection whose predicate holds for every consumer of the scan may merge
// into them. An or_to_union branch filters a SHARED input with a predicate
// that is only one partition of the OR: merging it would AND every branch's
// partition predicate into the common scan and empty the whole union.
// The same holds for a filter pushed into ONE branch of a set operation
// (push_filter_past_setop): the FULL OUTER JOIN decomposition's left-outer
// branch and its anti-join branch read the same base scans, so a WHERE
// conjunct merged into a scan from the left-outer branch hid rows the anti
// branch needs to decide which right rows are unmatched (spurious NULL-padded
// rows appeared).
// Groups derived from such a Selection inherit the mark (Group::branch_local),
// so the predicate stays branch-local however far it is pushed.
bool SelectionMayStrengthenSharedScans(const Memo& memo,
                                       GroupId selection_group) {
  return !memo.Get(selection_group).branch_local;
}

// Marks `derived` as carrying a branch-local predicate when `source` does.
void InheritBranchLocal(Memo& memo, GroupId derived, GroupId source) {
  if (memo.Get(source).branch_local) {
    memo.Get(derived).branch_local = true;
  }
}

// Pushing a single-relation conjunct into a shared scan group is only sound
// when every join alternative over that group is an inner join. A memo group
// can hold both kJoin and kOuterJoin alternatives (RIGHT is normalized to a
// swapped LEFT, FULL is decomposed), and an outer join NULL-supplies one side:
// filtering that side's scan before the join would remove padded rows.
namespace {
bool HasOuterJoinAlternative(const Memo& memo, GroupId group) {
  return std::ranges::any_of(
      memo.Get(group).expressions, [](const LogicalExpression& alternative) {
        return alternative.operation == LogicalOperator::kOuterJoin;
      });
}
}  // namespace

// Extract per-table local conditions from an OR predicate that touches
// multiple tables.  For each table involved, collect the conjuncts from every
// OR branch that reference only that table.  If every branch has at least one
// local conjunct for a given table, the local disjunction is pushed to that
// table's scan filter as a selective pre-filter. The caller excludes outer
// joins.
//
// Example: OR(AND(t1.a=1, t2.b=2), AND(t1.a=3, t2.b=4))
//   → t1 scan filter: OR(t1.a=1, t1.a=3)
//   → t2 scan filter: OR(t2.b=2, t2.b=4)
namespace {
void PushOrLocalConditions(Memo& memo, const Expression& or_expr) {
  if (!or_expr || or_expr->Type() != TypeTag::kBinaryExp ||
      or_expr->AsBinaryExpression().Op() != BinaryOperation::kOr) {
    return;
  }
  const std::vector<Expression> branches =
      tinylamb::relational_detail::SplitDisjuncts(or_expr);
  if (branches.size() < 2) {
    return;
  }
  // Collect all table names touched by the OR. Refuse if any column inside a
  // branch conjunct is unqualified (cannot safely attribute to one relation).
  std::unordered_set<std::string> all_tables;
  for (const Expression& branch : branches) {
    for (const ColumnName& col : branch->TouchedColumns()) {
      if (!col.schema.empty()) {
        all_tables.insert(col.schema);
      }
    }
  }
  // For each table, try to extract local conditions from every branch.
  for (const std::string& table : all_tables) {
    if (!memo.ContainsRelation({table})) {
      continue;
    }
    std::vector<Expression> local_branches;
    local_branches.reserve(branches.size());
    bool every_branch_has_local = true;
    for (const Expression& branch : branches) {
      const auto branch_conjuncts = SplitConjuncts(branch);
      std::vector<Expression> local;
      local.reserve(branch_conjuncts.size());
      for (const Expression& conjunct : branch_conjuncts) {
        if (!SafePlannerExpression(memo, conjunct)) {
          continue;
        }
        std::unordered_set<std::string> touched;
        bool has_unqualified = false;
        for (const ColumnName& col : conjunct->TouchedColumns()) {
          if (col.schema.empty()) {
            has_unqualified = true;
            break;
          }
          touched.insert(col.schema);
        }
        if (!has_unqualified && touched.size() == 1 &&
            touched.contains(table)) {
          local.push_back(conjunct);
        }
      }
      if (local.empty()) {
        // This branch has no condition on this table; the local
        // disjunction cannot safely filter (a branch without a
        // condition on this table is always true for this table).
        every_branch_has_local = false;
        break;
      }
      local_branches.push_back(CombineConjuncts(local));
    }
    if (every_branch_has_local && local_branches.size() >= 2) {
      memo.MergeScanFilter(
          memo.EnsureGroup({table}),
          tinylamb::relational_detail::CombineDisjuncts(local_branches));
    }
  }
}
}  // namespace

// Add safe scan filters without removing conjuncts from the Selection.
namespace {
void PushSingleRelationConjuncts(Memo& memo, GroupId input,
                                 const Expression& predicate) {
  for (const Expression& conjunct : SplitConjuncts(predicate)) {
    if (!conjunct) {
      continue;
    }
    const auto columns = conjunct->TouchedColumns();
    const bool has_unqualified = std::ranges::any_of(
        columns, [](const ColumnName& col) { return col.schema.empty(); });
    const Expression candidate =
        has_unqualified ? QualifyScanConjunct(memo, input, conjunct) : conjunct;
    if (!candidate) {
      continue;
    }
    std::unordered_set<std::string> touched;
    for (const auto& column :
         has_unqualified ? candidate->TouchedColumns() : columns) {
      touched.insert(column.schema);
    }
    if (touched.size() == 1 && memo.ContainsRelation({*touched.begin()}) &&
        ((!has_unqualified && SafePlannerExpression(memo, candidate)) ||
         SafeExtendedScanConjunct(memo, candidate))) {
      memo.MergeScanFilter(memo.EnsureGroup({*touched.begin()}), candidate);
      continue;
    }
    // For cross-table OR predicates, extract per-table local conditions
    // and push them to each table's scan filter.
    if (!has_unqualified && touched.size() > 1 &&
        conjunct->Type() == TypeTag::kBinaryExp &&
        conjunct->AsBinaryExpression().Op() == BinaryOperation::kOr &&
        SafePlannerExpression(memo, conjunct)) {
      PushOrLocalConditions(memo, conjunct);
    }
  }
}
}  // namespace

bool ContainsAggregate(const Expression& expression) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kAggregateExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expression), ContainsAggregate);
}

namespace {
bool OutputMatchesColumn(const NamedExpression& output,
                         const ColumnName& column) {
  // Qualified-name matching only.  A bare-name fallback (output "a" vs
  // predicate column t2.a) rewrites the predicate onto the FIRST output
  // named "a" -- possibly a different relation's column -- and pushes the
  // filter below the projection against the wrong data.
  if (!output.name.empty() && output.name == column.ToString()) {
    return true;
  }
  if (output.expression && output.expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& source =
        output.expression->AsColumnValue().GetColumnName();
    return source == column;
  }
  return false;
}
}  // namespace

namespace {
std::optional<Expression> RewriteThroughOutputs(
    const Expression& expression,
    const std::vector<NamedExpression>& outputs) {  // NOLINT(misc-no-recursion)
  if (!expression) {
    return expression;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& column = expression->AsColumnValue().GetColumnName();
    for (const NamedExpression& output : outputs) {
      if (OutputMatchesColumn(output, column)) {
        return output.expression;
      }
    }
    return std::nullopt;
  }
  std::vector<Expression> children = ExpressionChildren(expression);
  if (children.empty()) {
    return expression;
  }
  std::vector<Expression> rewritten;
  rewritten.reserve(children.size());
  for (const Expression& child : children) {
    std::optional<Expression> mapped = RewriteThroughOutputs(child, outputs);
    if (!mapped) {
      return std::nullopt;
    }
    rewritten.push_back(std::move(*mapped));
  }
  return WithExpressionChildren(expression, std::move(rewritten));
}
}  // namespace

namespace {
std::vector<NamedExpression> GroupingOutputs(
    const std::vector<NamedExpression>& outputs) {
  std::vector<NamedExpression> grouping;
  grouping.reserve(outputs.size());
  for (const NamedExpression& output : outputs) {
    if (!ContainsAggregate(output.expression)) {
      grouping.push_back(output);
    }
  }
  return grouping;
}
}  // namespace

// True when catalog schemas prove `left` and `right` have different ValueTypes
// or different collations. Cross-type numeric equality (e.g. INT64 `2^53 + 1`
// vs DOUBLE `2^53`) and mixed-collation string equality (e.g. binary VARCHAR
// vs `und:ci` VARCHAR) are NOT transitive and do not preserve order
// comparisons; when schemas are absent (synthetic memo unit tests), keep the
// untyped behavior.
// Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
//   (cpp_cross_type_int64_double_nontransitive_bug,
//    same_domain_infer_join_constants_and_inequalities_sound)
bool ColumnsProvenDifferentType(const Memo& memo, const ColumnName& left,
                                const ColumnName& right) {
  if (left.schema.empty() || right.schema.empty()) {
    return false;
  }
  const auto& schemas = memo.GetTableSchemas();
  const auto lf = schemas.find(left.schema);
  const auto rf = schemas.find(right.schema);
  if (lf == schemas.end() || rf == schemas.end()) {
    return false;
  }
  const int lo = lf->second.Offset(ColumnName("", left.name));
  const int ro = rf->second.Offset(ColumnName("", right.name));
  if (lo < 0 || ro < 0) {
    return false;
  }
  const Column& lcol = lf->second.GetColumn(static_cast<size_t>(lo));
  const Column& rcol = rf->second.GetColumn(static_cast<size_t>(ro));
  return lcol.Type() != rcol.Type() ||
         lcol.GetCollation() != rcol.GetCollation();
}

bool ColumnHasNonBinaryCollation(const Memo& memo, const ColumnName& col) {
  if (col.schema.empty()) {
    return false;
  }
  const auto& schemas = memo.GetTableSchemas();
  const auto it = schemas.find(col.schema);
  if (it == schemas.end()) {
    return false;
  }
  const int off = it->second.Offset(ColumnName("", col.name));
  if (off < 0) {
    return false;
  }
  return it->second.GetColumn(static_cast<size_t>(off)).GetCollation() != 0;
}

bool RelationHasNonBinaryCollation(const Memo& memo,
                                   const std::string& relation) {
  const auto& schemas = memo.GetTableSchemas();
  const auto it = schemas.find(relation);
  if (it == schemas.end()) {
    return false;
  }
  const Schema& schema = it->second;
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (schema.GetColumn(i).GetCollation() != 0) {
      return true;
    }
  }
  return false;
}

namespace {
Expression BuildEqualityOnAllColumns(const Memo& memo,
                                     const LogicalExpression& expression,
                                     GroupId left_group_id,
                                     GroupId right_group_id) {
  if (expression.predicate && *expression.predicate) {
    return CanonicalizeConjuncts(*expression.predicate);
  }
  const Group& left_group = memo.Get(left_group_id);
  const Group& right_group = memo.Get(right_group_id);
  const std::string left_rel =
      left_group.relations.empty() ? "" : left_group.relations.front();
  const std::string right_rel =
      right_group.relations.empty() ? "" : right_group.relations.front();

  // INTERSECT/EXCEPT compare rows with set semantics: two rows are
  // duplicates when their columns are equal OR both NULL. Plain `=` is
  // null-rejecting, so a null-bearing row could never match its twin and
  // would be dropped from INTERSECT (or wrongly kept by EXCEPT). IS NOT
  // DISTINCT FROM reproduces the set-op comparison exactly, and the
  // implementation rules route it through the null-safe hash-join key path.
  constexpr BinaryOperation kRowEquality = BinaryOperation::kIsNotDistinctFrom;

  // Resolve set-op output column `i` to the source column inside branch `g`.
  // The set-op output name may be an alias (`SELECT v AS w`) and, in a
  // multi-relation branch, `relations.front()` need not be the relation that
  // owns the column. Recover the real source from the branch's target list;
  // only fall back to the output name (qualified by the sole relation) when
  // no target list is available. A multi-relation branch with a bare column
  // has no provable owner, so the caller must decline the rewrite.
  // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
  //   (repaired_intersect_to_semijoin_sound, repaired_except_to_antijoin_sound,
  //    cpp_intersect_except_nan_isNotDistinctFrom_bug,
  //    cpp_intersect_computed_alias_bug)
  // Note: SetOperationExecutor treats NaN == NaN as equal in INTERSECT/EXCEPT,
  // whereas BinaryOperation::kIsNotDistinctFrom delegates non-null equality to
  // `=` (where NaN = NaN is FALSE). Exclude DOUBLE/ARRAY columns accordingly.
  const auto is_nan_free_setop_domain = [](ValueType t) {
    return t == ValueType::kInt64 || t == ValueType::kVarChar ||
           t == ValueType::kDate || t == ValueType::kBytes;
  };
  const auto column_domain_safe = [&](const ColumnName& col,
                                      std::optional<ValueType> known_type) {
    const auto& schemas = memo.GetTableSchemas();
    if (!schemas.empty() && !col.schema.empty()) {
      if (const auto found = schemas.find(col.schema); found != schemas.end()) {
        const int offset = found->second.Offset(ColumnName("", col.name));
        if (offset >= 0) {
          const Column& col_meta =
              found->second.GetColumn(static_cast<size_t>(offset));
          if (col_meta.IsVector()) {
            return false;
          }
          return is_nan_free_setop_domain(col_meta.Type());
        }
      }
    }
    if (known_type.has_value() && *known_type != ValueType::kNull) {
      return is_nan_free_setop_domain(*known_type);
    }
    if (schemas.empty()) {
      // No catalog information means the column type is unknown: a DOUBLE
      // (including a NaN produced without any table, e.g. 0.0/0.0) could be
      // present, so this must fail closed like the missing-schema cases below.
      return false;
    }
    return false;
  };

  const auto resolve_column =
      [&memo](const Group& g, size_t i, const ColumnName& name,
              const std::string& rel) -> std::optional<ColumnName> {
    ColumnName col = name;
    bool resolved_from_targets = false;
    for (const auto& expr : g.expressions) {
      if (expr.target_list.empty()) {
        continue;
      }
      if (i >= expr.target_list.size()) {
        return std::nullopt;
      }
      const NamedExpression& target = expr.target_list[i];
      if (!target.expression ||
          target.expression->Type() != TypeTag::kColumnValue) {
        // A computed branch expression (`SELECT a + 10 AS a`) is NOT equal to
        // the base table column `t1.a`; decline so SetOperationPlan executes.
        return std::nullopt;
      }
      col = target.expression->AsColumnValue().GetColumnName();
      resolved_from_targets = true;
      break;
    }
    if (!resolved_from_targets) {
      if (g.relations.size() == 1 && !rel.empty()) {
        const auto& schemas = memo.GetTableSchemas();
        if (const auto found = schemas.find(rel); found != schemas.end()) {
          if (i >= found->second.ColumnCount()) {
            return std::nullopt;
          }
          col = found->second.GetColumn(i).Name();
        }
      }
    }
    if (col.schema.empty() && g.relations.size() <= 1 && !rel.empty()) {
      col.schema = rel;
    }
    if (col.schema.empty() && g.relations.size() > 1) {
      return std::nullopt;
    }
    return col;
  };

  std::vector<Expression> conjuncts;
  conjuncts.reserve(std::max<size_t>(expression.output_schema.ColumnCount(),
                                     expression.target_list.size()));

  if (expression.output_schema.ColumnCount() > 0) {
    for (size_t i = 0; i < expression.output_schema.ColumnCount(); ++i) {
      const Column& out_col = expression.output_schema.GetColumn(i);
      if (out_col.IsVector()) {
        return Expression{};
      }
      const ColumnName name = out_col.Name();
      const auto left_col = resolve_column(left_group, i, name, left_rel);
      const auto right_col = resolve_column(right_group, i, name, right_rel);
      if (!left_col || !right_col ||
          !column_domain_safe(*left_col, out_col.Type()) ||
          !column_domain_safe(*right_col, out_col.Type())) {
        return Expression{};
      }
      conjuncts.push_back(BinaryExpressionExp(
          ColumnValueExp(*left_col), kRowEquality, ColumnValueExp(*right_col)));
    }
  } else if (!expression.target_list.empty()) {
    for (size_t i = 0; i < expression.target_list.size(); ++i) {
      const ColumnName name(expression.target_list[i].name);
      const auto left_col = resolve_column(left_group, i, name, left_rel);
      const auto right_col = resolve_column(right_group, i, name, right_rel);
      if (!left_col || !right_col ||
          !column_domain_safe(*left_col, std::nullopt) ||
          !column_domain_safe(*right_col, std::nullopt)) {
        return Expression{};
      }
      conjuncts.push_back(BinaryExpressionExp(
          ColumnValueExp(*left_col), kRowEquality, ColumnValueExp(*right_col)));
    }
  } else {
    const auto find_schema_or_targets =
        [](const Group& g) -> std::pair<Schema, std::vector<NamedExpression>> {
      for (const auto& expr : g.expressions) {
        if (expr.output_schema.ColumnCount() > 0) {
          return {expr.output_schema, expr.target_list};
        }
        if (!expr.target_list.empty()) {
          return {expr.output_schema, expr.target_list};
        }
      }
      return {};
    };
    auto [left_sch, left_targets] = find_schema_or_targets(left_group);
    auto [right_sch, right_targets] = find_schema_or_targets(right_group);
    if (!left_targets.empty() && left_targets.size() == right_targets.size()) {
      for (size_t i = 0; i < left_targets.size(); ++i) {
        if (!left_targets[i].expression || !right_targets[i].expression ||
            left_targets[i].expression->Type() != TypeTag::kColumnValue ||
            right_targets[i].expression->Type() != TypeTag::kColumnValue) {
          return Expression{};
        }
        const ColumnName lcol =
            left_targets[i].expression->AsColumnValue().GetColumnName();
        const ColumnName rcol =
            right_targets[i].expression->AsColumnValue().GetColumnName();
        if (!column_domain_safe(lcol, std::nullopt) ||
            !column_domain_safe(rcol, std::nullopt)) {
          return Expression{};
        }
        conjuncts.push_back(BinaryExpressionExp(left_targets[i].expression,
                                                kRowEquality,
                                                right_targets[i].expression));
      }
    } else if (left_sch.ColumnCount() > 0 &&
               left_sch.ColumnCount() == right_sch.ColumnCount()) {
      for (size_t i = 0; i < left_sch.ColumnCount(); ++i) {
        ColumnName left_col = left_sch.GetColumn(i).Name();
        ColumnName right_col = right_sch.GetColumn(i).Name();
        if (left_col.schema.empty()) {
          if (left_group.relations.size() > 1) {
            return Expression{};
          }
          if (!left_rel.empty()) {
            left_col.schema = left_rel;
          }
        }
        if (right_col.schema.empty()) {
          if (right_group.relations.size() > 1) {
            return Expression{};
          }
          if (!right_rel.empty()) {
            right_col.schema = right_rel;
          }
        }
        if (!column_domain_safe(left_col, left_sch.GetColumn(i).Type()) ||
            !column_domain_safe(right_col, right_sch.GetColumn(i).Type())) {
          return Expression{};
        }
        conjuncts.push_back(BinaryExpressionExp(
            ColumnValueExp(left_col), kRowEquality, ColumnValueExp(right_col)));
      }
    }
  }

  if (conjuncts.empty()) {
    return Expression{};
  }

  return CanonicalizeConjuncts(CombineConjuncts(conjuncts));
}
}  // namespace

bool IsSameTable(const std::string& t1, const std::string& t2) {
  if (t1 == t2) {
    return true;
  }
  if (t1.empty() || t2.empty()) {
    return false;
  }
  auto strip_alias = [](std::string s) {
    const size_t pos = s.rfind('_');
    if (pos != std::string::npos && pos + 1 < s.size()) {
      bool all_digits = true;
      for (size_t i = pos + 1; i < s.size(); ++i) {
        if (!std::isdigit(static_cast<unsigned char>(s[i]))) {
          all_digits = false;
          break;
        }
      }
      if (all_digits) {
        return s.substr(0, pos);
      }
    }
    return s;
  };
  std::string base1 = strip_alias(t1);
  std::string base2 = strip_alias(t2);
  return !base1.empty() && base1 == base2;
}

namespace {
bool AreFiltersEquivalent(const Expression& f1, const std::string& r1,
                          const Expression& f2, const std::string& r2) {
  if (!f1 && !f2) {
    return true;
  }
  if (!f1 || !f2) {
    return false;
  }
  if (!SafeToReduceEvaluationCount(f1) || !SafeToReduceEvaluationCount(f2) ||
      ContainsParameterSlot(f1) || ContainsParameterSlot(f2)) {
    return false;
  }
  // Rebind only the table alias inside ColumnValue nodes rather than mutating
  // string renderings (raw substring replace collides with literals like `'a'`
  // or column names containing the alias substring).
  auto rebind_rel = [&](auto& self,  // NOLINT(misc-no-recursion)
                        const Expression& expr,
                        const std::string& from_rel) -> Expression {
    if (!expr) {
      return expr;
    }
    if (expr->Type() == TypeTag::kColumnValue) {
      ColumnName col = expr->AsColumnValue().GetColumnName();
      if (col.schema == from_rel || (col.schema.empty() && !from_rel.empty())) {
        col.schema = "$T";
      }
      return ColumnValueExp(col);
    }
    std::vector<Expression> children = ExpressionChildren(expr);
    if (children.empty()) {
      return expr;
    }
    for (Expression& child : children) {
      child = self(self, child, from_rel);
    }
    return WithExpressionChildren(expr, std::move(children));
  };
  return ExpressionIdentity(rebind_rel(rebind_rel, f1, r1)) ==
         ExpressionIdentity(rebind_rel(rebind_rel, f2, r2));
}
}  // namespace

namespace {
std::optional<std::string> SingleUniqueKeyEquality(
    const Memo& memo, const Expression& predicate, const std::string& r1,
    const std::string& r2, const std::string& unique_relation) {
  if (!predicate) {
    return std::nullopt;
  }
  // The predicate must be EXACTLY the key equality: eliminating a join whose
  // condition carries additional conjuncts would drop them.
  const std::vector<Expression> conjuncts = SplitConjuncts(predicate);
  if (conjuncts.size() != 1 || !conjuncts[0] ||
      conjuncts[0]->Type() != TypeTag::kBinaryExp) {
    return std::nullopt;
  }
  const auto& binary = conjuncts[0]->AsBinaryExpression();
  if (binary.Op() != BinaryOperation::kEquals ||
      binary.Left()->Type() != TypeTag::kColumnValue ||
      binary.Right()->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  const ColumnName& c1 = binary.Left()->AsColumnValue().GetColumnName();
  const ColumnName& c2 = binary.Right()->AsColumnValue().GetColumnName();
  const bool forward = c1.schema == r1 && c2.schema == r2;
  const bool backward = c1.schema == r2 && c2.schema == r1;
  if ((!forward && !backward) || c1.name != c2.name) {
    return std::nullopt;
  }
  // Uniqueness must be proven from the catalog-published schema; a name
  // that merely looks like a key proves nothing.
  const auto& schemas = memo.GetTableSchemas();
  const auto found = schemas.find(unique_relation);
  if (found == schemas.end()) {
    return std::nullopt;
  }
  const int offset = found->second.Offset(ColumnName("", c1.name));
  if (offset < 0) {
    return std::nullopt;
  }
  const Column& unique_col =
      found->second.GetColumn(static_cast<size_t>(offset));
  if (!unique_col.GetConstraint().IsUnique()) {
    return std::nullopt;
  }
  // When both relation schemas are known, reject lossy cross-type pairs (such
  // as DOUBLE = INT64 PK where multiple INT64 keys round to one double) and
  // mixed signedness or differing non-binary column collations.
  const auto other_rel = unique_relation == r1 ? r2 : r1;
  const auto other_found = schemas.find(other_rel);
  if (other_found != schemas.end()) {
    const ColumnName& other_name =
        (forward ? (unique_relation == r1 ? c2 : c1)
                 : (unique_relation == r1 ? c1 : c2));
    const int other_offset =
        other_found->second.Offset(ColumnName("", other_name.name));
    if (other_offset < 0) {
      return std::nullopt;
    }
    const Column& other_col =
        other_found->second.GetColumn(static_cast<size_t>(other_offset));
    if (unique_col.Type() != other_col.Type() ||
        unique_col.IsUnsigned() != other_col.IsUnsigned() ||
        unique_col.IsInterval() != other_col.IsInterval() ||
        unique_col.GetTextDomain() != other_col.GetTextDomain() ||
        unique_col.GetCollation() != other_col.GetCollation() ||
        CollationOf(unique_col.GetCollation()) == Collation::kCaseInsensitive) {
      return std::nullopt;
    }
  }
  return c1.name;
}
}  // namespace

// True when the column is declared NOT NULL (or a primary key) in the
// relation's catalog-published schema.  Unknown schemas refuse.
bool ColumnIsDeclaredNonNull(const Memo& memo, const std::string& relation,
                             const ColumnName& column) {
  const auto& schemas = memo.GetTableSchemas();
  const auto found = schemas.find(relation);
  if (found == schemas.end()) {
    return false;
  }
  const int offset = found->second.Offset(ColumnName("", column.name));
  if (offset < 0) {
    return false;
  }
  return found->second.GetColumn(static_cast<size_t>(offset)).IsNotNull();
}

namespace {
void InferJoinPredicates(Memo& memo, const Expression& join_predicate) {
  if (!join_predicate) {
    return;
  }
  for (const Expression& conjunct : SplitConjuncts(join_predicate)) {
    if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (binary.Op() != BinaryOperation::kEquals || !binary.Left() ||
        !binary.Right() || binary.Left()->Type() != TypeTag::kColumnValue ||
        binary.Right()->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const ColumnName left = binary.Left()->AsColumnValue().GetColumnName();
    const ColumnName right = binary.Right()->AsColumnValue().GetColumnName();
    if (ColumnsProvenDifferentType(memo, left, right)) {
      continue;
    }
    const auto push = [&](const ColumnName& from, const ColumnName& to) {
      if (from.schema.empty() || to.schema.empty()) {
        return;
      }
      // A conjunct may reference a table outside this memo's join graph
      // (e.g. an outer reference under Apply); skip the push instead of
      // tripping RelationMask's CHECK.
      if (!memo.ContainsRelation({from.schema, to.schema})) {
        return;
      }
      const Expression from_filter =
          memo.Get(memo.EnsureGroup({from.schema})).filter;
      if (!from_filter) {
        return;
      }
      bool inferred_constant = false;
      for (const Expression& filter_conjunct : SplitConjuncts(from_filter)) {
        if (!filter_conjunct) {
          continue;
        }
        if (filter_conjunct->Type() == TypeTag::kInExp) {
          const auto& in = filter_conjunct->AsInExpression();
          if (in.child_ && in.child_->Type() == TypeTag::kColumnValue &&
              !in.list_.empty() &&
              in.child_->AsColumnValue().GetColumnName() == from &&
              std::ranges::all_of(in.list_, [](const Expression& item) {
                return item && item->Type() == TypeTag::kConstantValue;
              })) {
            memo.MergeScanFilter(memo.EnsureGroup({to.schema}),
                                 InExpressionExp(ColumnValueExp(to), in.list_));
          }
          continue;
        }
        if (filter_conjunct->Type() == TypeTag::kUnaryExp) {
          const auto& unary = filter_conjunct->AsUnaryExpression();
          if (unary.Op() == UnaryOperation::kIsNotNull && unary.Child() &&
              unary.Child()->Type() == TypeTag::kColumnValue &&
              unary.Child()->AsColumnValue().GetColumnName() == from) {
            memo.MergeScanFilter(
                memo.EnsureGroup({to.schema}),
                UnaryExpressionExp(ColumnValueExp(to),
                                   UnaryOperation::kIsNotNull));
          }
          continue;
        }
        if (filter_conjunct->Type() != TypeTag::kBinaryExp) {
          continue;
        }
        const auto& f_bin = filter_conjunct->AsBinaryExpression();
        const BinaryOperation op = f_bin.Op();
        if (!f_bin.Left() || !f_bin.Right()) {
          continue;
        }
        if (op == BinaryOperation::kLike) {
          if (f_bin.Left()->Type() == TypeTag::kColumnValue &&
              f_bin.Right()->Type() == TypeTag::kConstantValue &&
              f_bin.Left()->AsColumnValue().GetColumnName() == from) {
            const Value& pattern = f_bin.Right()->AsConstantValue().GetValue();
            if (!pattern.IsNull() && pattern.type == ValueType::kVarChar) {
              memo.MergeScanFilter(
                  memo.EnsureGroup({to.schema}),
                  BinaryExpressionExp(ColumnValueExp(to),
                                      BinaryOperation::kLike, f_bin.Right()));
            }
          }
          continue;
        }
        // Share the original constant (including parameter slots) on both
        // sides. A conflicting second equality cannot add useful selectivity.
        if (op == BinaryOperation::kEquals && inferred_constant) {
          continue;
        }
        if (op != BinaryOperation::kEquals &&
            op != BinaryOperation::kNotEquals &&
            op != BinaryOperation::kLessThan &&
            op != BinaryOperation::kLessThanEquals &&
            op != BinaryOperation::kGreaterThan &&
            op != BinaryOperation::kGreaterThanEquals) {
          continue;
        }
        if (f_bin.Left()->Type() == TypeTag::kColumnValue &&
            f_bin.Right()->Type() == TypeTag::kConstantValue) {
          if (f_bin.Left()->AsColumnValue().GetColumnName() == from) {
            inferred_constant |= op == BinaryOperation::kEquals;
            memo.MergeScanFilter(
                memo.EnsureGroup({to.schema}),
                BinaryExpressionExp(ColumnValueExp(to), f_bin.Op(),
                                    f_bin.Right()));
          }
        } else if (f_bin.Right()->Type() == TypeTag::kColumnValue &&
                   f_bin.Left()->Type() == TypeTag::kConstantValue) {
          if (f_bin.Right()->AsColumnValue().GetColumnName() == from) {
            inferred_constant |= op == BinaryOperation::kEquals;
            Expression target = ColumnValueExp(to);
            memo.MergeScanFilter(
                memo.EnsureGroup({to.schema}),
                op == BinaryOperation::kEquals
                    ? BinaryExpressionExp(target, op, f_bin.Left())
                    : BinaryExpressionExp(f_bin.Left(), op, target));
          }
        }
      }
    };
    push(left, right);
    push(right, left);
  }
}

std::pair<std::vector<std::string>, std::vector<std::string>>
GreedyConnectedSplit(const Memo& memo,
                     const std::vector<std::string>& relations) {
  const uint64_t within = memo.RelationMask(relations);
  std::string best_pivot = relations.front();
  double largest = -1.0;
  const bool connected = memo.InducedSubgraphConnected(within);
  for (const std::string& pivot : relations) {
    const uint64_t pivot_mask = memo.RelationMask({pivot});
    // Peel a large peripheral relation so the smaller, filtered relations
    // combine first, without disconnecting the remainder of a connected graph.
    if (connected && !memo.InducedSubgraphConnected(within & ~pivot_mask)) {
      continue;
    }
    const double rows = memo.RelationRows(pivot);
    if (rows > largest) {
      largest = rows;
      best_pivot = pivot;
    }
  }
  std::vector<std::string> left{best_pivot};
  std::vector<std::string> right;
  right.reserve(relations.size() - 1);
  for (const std::string& relation : relations) {
    if (relation != best_pivot) {
      right.push_back(relation);
    }
  }
  return {std::move(left), std::move(right)};
}
}  // namespace

// Fingerprints are an internal, locale-independent encoding. IdentityBuffer
// avoids stream overhead for its own payload; the enclosing Fingerprint()
// still uses an ostringstream for the full expression encoding.
class IdentityBuffer {
 public:
  void Reserve(size_t capacity) { text_.reserve(capacity); }
  IdentityBuffer& operator<<(std::string_view text) {
    text_.append(text);
    return *this;
  }
  IdentityBuffer& operator<<(const char* text) {
    text_.append(text);
    return *this;
  }
  IdentityBuffer& operator<<(char value) {
    text_.push_back(value);
    return *this;
  }
  IdentityBuffer& operator<<(bool value) {
    return *this << static_cast<unsigned>(value);
  }
  template <std::integral Integer>
  IdentityBuffer& operator<<(Integer value) {
    static_assert(sizeof(Integer) <= sizeof(uint64_t));
    std::array<char, 32> digits{};
    const auto converted =
        std::to_chars(digits.data(), digits.data() + digits.size(), value);
    text_.append(digits.data(),
                 static_cast<size_t>(converted.ptr - digits.data()));
    return *this;
  }
  IdentityBuffer& operator<<(const void* pointer) {
    const auto address = reinterpret_cast<uintptr_t>(pointer);
    if (address != 0) {
      text_.append("0x");
    }
    std::array<char, 2 * sizeof(uintptr_t)> digits{};
    const auto converted = std::to_chars(
        digits.data(), digits.data() + digits.size(), address, 16);
    text_.append(digits.data(),
                 static_cast<size_t>(converted.ptr - digits.data()));
    return *this;
  }
  [[nodiscard]] std::string Take() && { return std::move(text_); }

 private:
  std::string text_;
};

namespace {
void AppendIdentityString(IdentityBuffer& out, std::string_view text) {
  out << text.size() << ':' << text;
}
}  // namespace

namespace {
void AppendIdentityExpression(IdentityBuffer& out,
                              const Expression& expression);
}  // namespace

namespace {
void AppendIdentityValue(IdentityBuffer& out, const Value& value) {
  out << "v" << static_cast<int>(value.type) << ':'
      << static_cast<unsigned>(value.Collation()) << ':'
      << static_cast<int>(value.IsUnsigned()) << ':'
      << static_cast<int>(value.IsInterval()) << ':';
  switch (value.type) {
    case ValueType::kNull:
      break;
    case ValueType::kInt64:
    case ValueType::kDate:
      out << value.value.int_value;
      break;
    case ValueType::kDouble:
      out << std::bit_cast<uint64_t>(value.value.double_value);
      break;
    case ValueType::kNumeric:
      out << value.value.numeric_value.RawHi() << ':'
          << value.value.numeric_value.RawLo() << ':'
          << static_cast<unsigned>(value.value.numeric_value.Scale());
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      AppendIdentityString(out, value.value.varchar_value);
      break;
    case ValueType::kArray: {
      out << value.ArrayElements().size() << ':';
      for (const Value& element : value.ArrayElements()) {
        AppendIdentityValue(out, element);
        out << ';';
      }
      AppendIdentityString(out, value.ArrayElementSqlType());
      break;
    }
    case ValueType::kStruct: {
      out << value.StructFields().size() << ':';
      for (const auto& [name, field] : value.StructFields()) {
        AppendIdentityString(out, name);
        out << '=';
        AppendIdentityValue(out, field);
        out << ';';
      }
      break;
    }
  }
}
}  // namespace

namespace {
void AppendIdentityExpression(IdentityBuffer& out,
                              const Expression& expression) {
  if (!expression) {
    out << "<null>";
    return;
  }
  out << "e" << static_cast<int>(expression->Type()) << ':';
  switch (expression->Type()) {
    case TypeTag::kColumnValue: {
      const ColumnName& name = expression->AsColumnValue().GetColumnName();
      AppendIdentityString(out, name.schema);
      out << ':';
      AppendIdentityString(out, name.name);
      break;
    }
    case TypeTag::kConstantValue: {
      // A ParameterSlot is a constant node carrying the currently bound
      // value. Encoding that value would make every fingerprint depend on the
      // prepared statement's arguments; identify the slot instead, so the
      // same prepared plan keeps one identity across rebinding.
      const auto* slot = dynamic_cast<const ParameterSlot*>(expression.get());
      if (slot != nullptr) {
        out << "param:" << slot->Index() << ';';
        break;
      }
      AppendIdentityValue(out, expression->AsConstantValue().GetValue());
      break;
    }
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      out << static_cast<int>(binary.Op()) << ':';
      AppendIdentityExpression(out, binary.Left());
      out << ':';
      AppendIdentityExpression(out, binary.Right());
      break;
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      out << static_cast<int>(unary.Op()) << ':';
      AppendIdentityExpression(out, unary.Child());
      break;
    }
    case TypeTag::kAggregateExp: {
      const auto& aggregate = expression->AsAggregateExpression();
      out << static_cast<int>(aggregate.GetType()) << ':'
          << aggregate.Distinct() << ':'
          << static_cast<int>(aggregate.GetNullHandling()) << ':'
          << static_cast<int>(aggregate.Having()) << ':';
      AppendIdentityExpression(out, aggregate.Child());
      out << ':';
      AppendIdentityExpression(out, aggregate.HavingCondition());
      out << ':';
      AppendIdentityExpression(out, aggregate.SecondaryArg());
      out << ':';
      for (const Expression& arg : aggregate.TrailingArgs()) {
        AppendIdentityExpression(out, arg);
        out << ';';
      }
      out << ':';
      AppendIdentityExpression(out, aggregate.WhereFilter());
      out << ':';
      AppendIdentityString(out, aggregate.ArrayElementSqlType());
      out << ':' << aggregate.InnerLimit().has_value() << ':';
      if (aggregate.InnerLimit().has_value()) {
        out << *aggregate.InnerLimit();
      }
      out << ':';
      for (const WindowOrderTerm& term : aggregate.InnerOrderBy()) {
        AppendIdentityExpression(out, term.expression);
        out << ':' << term.ascending << ':'
            << (!term.nulls_first.has_value() ? 'd'
                                              : (*term.nulls_first ? 'f' : 'l'))
            << ';';
      }
      out << ':';
      for (const Expression& key : aggregate.InnerGroupBy()) {
        AppendIdentityExpression(out, key);
        out << ';';
      }
      break;
    }
    case TypeTag::kFunctionCallExp: {
      const auto& function = expression->AsFunctionCallExpression();
      AppendIdentityString(out, function.FuncName());
      out << ':' << function.Args().size() << ':';
      for (const Expression& arg : function.Args()) {
        AppendIdentityExpression(out, arg);
        out << ';';
      }
      break;
    }
    case TypeTag::kQueryExp: {
      const auto& query = expression->AsQueryExpression();
      if (query.Query()) {
        const std::string fp = query.Query()->Fingerprint();
        out << fp.size() << ':' << fp << ':';
      } else {
        out << "<null>:";
      }
      out << query.Exists() << ':' << query.Negated() << ':'
          << static_cast<int>(query.Op()) << ':'
          << static_cast<int>(query.Mode()) << ':' << query.ArrayResult()
          << ':';
      AppendIdentityString(out, query.ArrayElementSqlType());
      out << ':';
      AppendIdentityExpression(out, query.Test());
      break;
    }
    case TypeTag::kWindowFunctionExp: {
      const auto& window = expression->AsWindowFunctionCallExpression();
      AppendIdentityString(out, window.function);
      out << ':' << window.distinct << ':' << window.respect_nulls << ':'
          << window.ignore_nulls << ':';
      for (const Expression& arg : window.args) {
        AppendIdentityExpression(out, arg);
        out << ';';
      }
      out << ':';
      AppendIdentityExpression(out, window.where_filter);
      out << ':';
      for (const Expression& key : window.partition_by) {
        AppendIdentityExpression(out, key);
        out << ';';
      }
      out << ':';
      for (const WindowOrderTerm& term : window.order_by) {
        AppendIdentityExpression(out, term.expression);
        out << ':' << term.ascending << ':'
            << (!term.nulls_first.has_value() ? 'd'
                                              : (*term.nulls_first ? 'f' : 'l'))
            << ';';
      }
      out << ':' << static_cast<int>(window.frame_unit) << ':'
          << static_cast<int>(window.frame_start.type) << ':';
      AppendIdentityExpression(out, window.frame_start.offset);
      out << ':' << static_cast<int>(window.frame_end.type) << ':';
      AppendIdentityExpression(out, window.frame_end.offset);
      out << ':' << window.has_frame << ':'
          << static_cast<int>(window.exclusion) << ':'
          << window.inner_limit.has_value() << ':';
      if (window.inner_limit.has_value()) {
        out << *window.inner_limit;
      }
      out << ':';
      for (const WindowOrderTerm& term : window.inner_order_by) {
        AppendIdentityExpression(out, term.expression);
        out << ':' << term.ascending << ':'
            << (!term.nulls_first.has_value() ? 'd'
                                              : (*term.nulls_first ? 'f' : 'l'))
            << ';';
      }
      break;
    }
    case TypeTag::kCastExp: {
      const auto& cast = expression->AsCastExpression();
      AppendIdentityString(out, cast.TargetTypeName());
      out << ':' << static_cast<int>(cast.TargetValueType()) << ':'
          << cast.ReturnNullOnError() << ':';
      AppendIdentityExpression(out, cast.Child());
      break;
    }
    case TypeTag::kCaseExp: {
      const auto& cas = expression->AsCaseExpression();
      out << cas.IsFromIf() << ':' << cas.when_clauses_.size() << ':';
      for (const auto& [cond, then_expr] : cas.when_clauses_) {
        AppendIdentityExpression(out, cond);
        out << ':';
        AppendIdentityExpression(out, then_expr);
        out << ';';
      }
      AppendIdentityExpression(out, cas.else_clause_);
      break;
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      AppendIdentityExpression(out, in.child_);
      out << ':' << in.list_.size() << ':';
      for (const Expression& item : in.list_) {
        AppendIdentityExpression(out, item);
        out << ';';
      }
      break;
    }
    case TypeTag::kArrayExp: {
      const auto& arr = expression->AsArrayExpression();
      AppendIdentityString(out, arr.ElementSqlType());
      out << ':' << arr.Elements().size() << ':';
      for (const Expression& elem : arr.Elements()) {
        AppendIdentityExpression(out, elem);
        out << ';';
      }
      break;
    }
    default:
      AppendIdentityString(out, expression->ToString());
      break;
  }
}
}  // namespace

std::string ExpressionIdentity(const Expression& expression) {
  IdentityBuffer out;
  AppendIdentityExpression(out, expression);
  return std::move(out).Take();
}

// Stable spelling of the legacy outer-join type (0=left, 1=right, 2=full),
// used by kOuterJoin fingerprints. Keeping it textual means re-ordering
// JoinKind or any other enum cannot rewrite an existing alternative's
// fingerprint (and therefore every derived-group tag that embeds it).
namespace {
std::string OuterJoinTypeName(uint8_t join_type) {
  switch (join_type) {
    case 0:
      return "left";
    case 1:
      return "right";
    case 2:
      return "full";
    default:
      return "unknown:" + std::to_string(static_cast<unsigned>(join_type));
  }
}
}  // namespace

// Stable, value-independent name for a logical operator. Embedding the raw
// enum integer would rewrite every fingerprint (and every derived-group tag
// that embeds one) as soon as a new LogicalOperator value is inserted, so the
// identity stays textual.
namespace {
std::string LogicalOperatorName(LogicalOperator op) {
  switch (op) {
    case LogicalOperator::kScan:
      return "scan";
    case LogicalOperator::kJoin:
      return "join";
    case LogicalOperator::kOuterJoin:
      return "outer_join";
    case LogicalOperator::kCrossJoin:
      return "cross_join";
    case LogicalOperator::kSemiJoin:
      return "semi_join";
    case LogicalOperator::kAntiJoin:
      return "anti_join";
    case LogicalOperator::kSelection:
      return "selection";
    case LogicalOperator::kProjection:
      return "projection";
    case LogicalOperator::kAggregation:
      return "aggregation";
    case LogicalOperator::kSort:
      return "sort";
    case LogicalOperator::kTopN:
      return "topn";
    case LogicalOperator::kDistinct:
      return "distinct";
    case LogicalOperator::kUnion:
      return "union";
    case LogicalOperator::kUnionAll:
      return "union_all";
    case LogicalOperator::kIntersect:
      return "intersect";
    case LogicalOperator::kIntersectAll:
      return "intersect_all";
    case LogicalOperator::kExcept:
      return "except";
    case LogicalOperator::kExceptAll:
      return "except_all";
    case LogicalOperator::kLimit:
      return "limit";
    case LogicalOperator::kEmpty:
      return "empty";
    case LogicalOperator::kValues:
      return "values";
    case LogicalOperator::kDummyScan:
      return "dummy_scan";
    case LogicalOperator::kWindow:
      return "window";
    case LogicalOperator::kUnnest:
      return "unnest";
    case LogicalOperator::kRecursiveCte:
      return "recursive_cte";
    case LogicalOperator::kApply:
      return "apply";
    case LogicalOperator::kSample:
      return "sample";
    case LogicalOperator::kRelational:
      return "relational";
  }
  // An unrecognised enum value must still get a distinct fingerprint:
  // collapsing every bad value to "unknown" would put semantically different
  // expressions in the same memo group ("one group, one meaning").
  return "unknown:" + std::to_string(static_cast<unsigned>(op));
}
}  // namespace

}  // namespace rule_detail

std::string LogicalExpression::Fingerprint() const {
  rule_detail::IdentityBuffer out;
  out.Reserve(128);
  out << LogicalOperatorName(operation) << ':' << table;
  for (GroupId child : children) {
    out << ':' << child;
  }
  if (operation == LogicalOperator::kOuterJoin) {
    out << "#j:" << OuterJoinTypeName(join_type);
  }
  if (predicate && *predicate) {
    out << "#p:" << ExpressionIdentity(*predicate);
  }
  for (const NamedExpression& item : target_list) {
    // A target expression can be a null handle when a rule built a
    // placeholder; the fingerprint must not dereference it (SIGSEGV).
    out << "#t:" << item.name << '=';
    if (item.expression) {
      out << ExpressionIdentity(item.expression);
    }
  }
  if (operation == LogicalOperator::kSort ||
      operation == LogicalOperator::kTopN) {
    out << "#s:";
    for (size_t i = 0; i < target_list.size(); ++i) {
      out << (i < sort_ascending.size() && sort_ascending[i] ? 'a' : 'd');
      char null_order = 'd';
      if (i < sort_nulls_first.size()) {
        const auto nulls_first = sort_nulls_first[i];
        if (nulls_first.has_value()) {
          null_order = nulls_first.value() ? 'f' : 'l';
        }
      }
      out << null_order;
    }
  }
  if (operation == LogicalOperator::kLimit) {
    out << "#l:" << limit_offset << ',' << limit_count;
    if (prior_limit_offset != 0) {
      out << ",prior=" << prior_limit_offset;
    }
    // WITH TIES exists on kLimit too (limit_push_through_sort forwards it);
    // without this the tied and untied variants collapse into one fingerprint.
    if (with_ties) {
      out << ",ties";
    }
  }
  if (operation == LogicalOperator::kTopN) {
    out << "#l:" << limit_offset << ',' << limit_count;
    if (prior_limit_offset != 0) {
      out << ",prior=" << prior_limit_offset;
    }
    if (with_ties) {
      out << ",ties";
    }
  }
  if (operation == LogicalOperator::kRelational) {
    // Identity must come from the statement's content, not the shared_ptr
    // address: two separately parsed/copied but equivalent statements are the
    // same alternative, and an in-place mutation must change the fingerprint.
    // Otherwise duplicates survive dedup and burn the expression cap.
    out << "#relational:";
    if (relational_statement) {
      const std::string fp = relational_statement->Fingerprint();
      out << fp.size() << ':' << fp;
    } else {
      out << "<null>";
    }
  }
  if (operation == LogicalOperator::kValues) {
    const std::vector<Row>& value_rows = ValuesRows();
    out << "#v:" << output_schema.ColumnCount() << ':' << value_rows.size();
    for (const Row& row : value_rows) {
      out << ':' << row.Count() << ':';
      for (size_t c = 0; c < row.Count(); ++c) {
        rule_detail::AppendIdentityValue(out, row[c]);
        out << ';';
      }
    }
  }
  if (output_schema.ColumnCount() > 0) {
    out << "#sc:";
    for (size_t i = 0; i < output_schema.ColumnCount(); ++i) {
      const auto& col = output_schema.GetColumn(i);
      out << col.Name().ToString() << ':' << static_cast<int>(col.Type()) << ':'
          << static_cast<int>(col.GetConstraint().ctype) << ':'
          << (col.IsNotNull() ? 1 : 0) << ';';
    }
  }
  // For kAggregation, AddExpression promotes a partition_by-only spelling to
  // grouping_sets and, when both are supplied, keeps partition_by merely as
  // partitioning metadata (grouping_sets is authoritative). Including both
  // lists here would split otherwise identical aggregates into different
  // fingerprints, so the metadata is deliberately left out of the key.
  const bool aggregation_has_grouping_sets =
      operation == LogicalOperator::kAggregation && !grouping_sets.empty();
  if (!partition_by.empty() && !aggregation_has_grouping_sets) {
    out << "#pb:";
    for (const Expression& expr : partition_by) {
      if (expr) {
        out << ExpressionIdentity(expr);
      }
      out << ';';
    }
  }
  if (!grouping_sets.empty()) {
    out << "#gs:";
    for (const Expression& expr : grouping_sets) {
      if (expr) {
        out << ExpressionIdentity(expr);
      }
      out << ';';
    }
  }
  if (!unnest_alias.empty()) {
    out << "#u:" << unnest_alias;
  }
  if (!offset_alias.empty()) {
    out << "#uo:" << offset_alias;
  }
  if (!cte_name.empty()) {
    out << "#cte:" << cte_name << ':' << depth_limit;
  }
  if (depth_spec.has_value()) {
    out << "#ds:" << depth_spec->column << ':' << depth_spec->lower << ':'
        << depth_spec->upper;
  }
  if (operation == LogicalOperator::kRecursiveCte) {
    out << "#rcte:";
    if (relational_statement) {
      const std::string fp = relational_statement->Fingerprint();
      out << fp.size() << ':' << fp;
    } else {
      out << "<null>";
    }
  }
  if (operation == LogicalOperator::kApply) {
    // Same content-based identity as kRelational: a pointer would vary per
    // process/allocation and defeat memo dedup and plan caching.
    out << "#apply:";
    if (relational_statement) {
      const std::string fp = relational_statement->Fingerprint();
      out << fp.size() << ':' << fp;
    } else {
      out << "<null>";
    }
    out << ':' << OuterJoinTypeName(join_type);
  }
  if (operation == LogicalOperator::kSample) {
    out << "#sample:" << TableSampleMethodName(sample_method) << ':'
        << TableSampleUnitName(sample_unit) << ':';
    if (sample_size) {
      out << ExpressionIdentity(sample_size);
    }
    out << ':';
    if (sample_seed && *sample_seed) {
      out << ExpressionIdentity(*sample_seed);
    }
    out << ':' << sample_with_weight << ':' << sample_weight_alias;
    out << ":pn=" << partition_by.size();
    for (const Expression& partition : partition_by) {
      out << ":p=";
      if (partition) {
        out << ExpressionIdentity(partition);
      }
      out << ';';
    }
  }
  return std::move(out).Take();
}

std::string Memo::GroupKey(const std::vector<std::string>& relations) {
  std::string key;
  key.reserve(relations.size() * 32);
  for (const std::string& relation : relations) {
    AppendInteger(key, relation.size());
    key.push_back(':');
    key.append(relation);
    key.push_back(';');
  }
  return key;
}

StatusOr<GroupId> Memo::TryBuild(const std::vector<std::string>& relations) {
  return TryBuild(relations, {});
}

StatusOr<GroupId> Memo::TryBuild(const std::vector<std::string>& relations,
                                 const std::vector<ConjunctInfo>& conjuncts) {
  if (relations.empty()) {
    return StatusError(StatusCode::kInvalidArgument, "empty join graph");
  }
  if (Normalize(relations).size() != relations.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "duplicate relation in join graph");
  }
  if (relations.size() >= std::numeric_limits<uint64_t>::digits) {
    return StatusError(StatusCode::kInvalidArgument,
                       "join graph is too large for enumeration");
  }
  const std::vector<std::string> normalized = Normalize(relations);
  if (relation_index_.empty()) {
    for (size_t i = 0; i < normalized.size(); ++i) {
      relation_index_.emplace(normalized[i], i);
    }
  } else {
    // Existing groups carry relation_mask values expressed in the bit
    // positions assigned by the first TryBuild, so a repeated build must reuse
    // that mapping. A proper subset (a small join built in a memo that already
    // knows a larger relation set) is fine as long as every relation is known;
    // requiring the *same* set would reject legitimate subset builds and fail
    // the whole query through the caller's ASSIGN_OR_RETURN.
    const bool known_relations =
        std::ranges::all_of(normalized, [this](const std::string& relation) {
          return relation_index_.contains(relation);
        });
    if (!known_relations) {
      return StatusError(StatusCode::kInvalidArgument,
                         "join graph relations differ from the existing memo");
    }
  }
  conjuncts_.clear();
  conjunct_masks_.clear();
  conjunct_root_only_.clear();
  for (const ConjunctInfo& info : conjuncts) {
    uint64_t mask = 0;
    bool outside = false;
    for (const std::string& relation : info.relations) {
      const auto found = relation_index_.find(relation);
      if (found == relation_index_.end()) {
        outside = true;
        continue;
      }
      mask |= uint64_t{1} << found->second;
    }
    // Record only in-graph endpoints here; a conjunct referencing anything
    // outside the graph is flagged root-only and excluded from every
    // connectivity/pushdown query below. Using ~0 here used to make it look
    // adjacent to every relation pair, which disabled the disconnected-join
    // fast path and pushed artificial cross products into the search.
    conjunct_masks_.push_back(mask);
    conjunct_root_only_.push_back(outside ? 1 : 0);
    conjuncts_.push_back(info.conjunct);
  }
  // Refresh every untagged group within this build's relation subset so
  // neither singleton scan filters nor existing join conditions inside the
  // rebuilt graph retain stale predicates from a prior TryBuild, while
  // preserving groups outside this subset.
  uint64_t build_mask = 0;
  for (const std::string& relation : normalized) {
    if (const auto found = relation_index_.find(relation);
        found != relation_index_.end()) {
      build_mask |= uint64_t{1} << found->second;
    }
  }
  for (Group& group : groups_) {
    if (!group.tag.empty() || (group.relation_mask & ~build_mask) != 0) {
      continue;
    }
    bool changed = false;
    if (group.relations.size() == 1) {
      const Expression refreshed = ScanFilterFor(group);
      const bool same =
          (!group.filter && !refreshed) ||
          (group.filter && refreshed &&
           ExpressionIdentity(group.filter) == ExpressionIdentity(refreshed));
      if (!same) {
        group.filter = refreshed;
        changed = true;
      }
    } else if (group.relations.size() > 1) {
      for (LogicalExpression& expr : group.expressions.expressions_) {
        if (expr.operation != LogicalOperator::kJoin ||
            expr.children.size() != 2) {
          continue;
        }
        const Expression refreshed =
            JoinConditionFor(Get(expr.children[0]), Get(expr.children[1]));
        const Expression existing =
            expr.predicate ? *expr.predicate : Expression{};
        const bool same =
            (!existing && !refreshed) ||
            (existing && refreshed &&
             ExpressionIdentity(existing) == ExpressionIdentity(refreshed));
        if (!same) {
          if (refreshed) {
            expr.predicate = refreshed;
          } else {
            expr.predicate.reset();
          }
          changed = true;
        }
      }
    }
    if (!changed) {
      continue;
    }
    group.logical_properties_expression_count.reset();
    group.logical_properties_stale = true;
    ++revision_;
    touched_groups_.push_back(group.id);
    // Readers of logical_properties (IS NOT NULL / uniqueness / equivalence
    // classes) consult it directly and do not check the stale flag. Leaving
    // the flag set here would keep a verdict derived from the previous
    // conjunct set alive across repeated TryBuild calls; mirror
    // MergeScanFilter/AddExpression and rebuild immediately.
    DeriveLogicalProperties(group.id);
  }
  return TryEnsureGroup(relations);
}

StatusOr<uint64_t> Memo::TryRelationMask(
    const std::vector<std::string>& relations) const {
  uint64_t mask = 0;
  for (const std::string& relation : relations) {
    const auto found = relation_index_.find(relation);
    if (found == relation_index_.end()) {
      return StatusError(StatusCode::kNotExists,
                         "relation outside the join graph: " + relation);
    }
    mask |= uint64_t{1} << found->second;
  }
  return mask;
}

uint64_t Memo::RelationMask(const std::vector<std::string>& relations) const {
  const StatusOr<uint64_t> mask = TryRelationMask(relations);
  if (!mask.HasValue()) {
    LOG(WARN) << "Memo::RelationMask: " << mask.GetStatus().GetMessage();
    return 0;
  }
  return mask.Value();
}

bool Memo::ContainsRelation(const std::vector<std::string>& relations) const {
  return std::ranges::all_of(relations, [this](const std::string& relation) {
    return relation_index_.contains(relation);
  });
}

Expression Memo::ScanFilterFor(const Group& group) const {
  std::vector<Expression> matching;
  matching.reserve(conjuncts_.size());
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) {
      continue;
    }
    if (conjunct_masks_[i] == group.relation_mask) {
      matching.push_back(conjuncts_[i]);
    }
  }
  if (matching.empty()) {
    return nullptr;
  }
  return CanonicalizeConjuncts(CombineConjuncts(matching));
}

Expression Memo::JoinConditionFor(const Group& left, const Group& right) const {
  const uint64_t union_mask = left.relation_mask | right.relation_mask;
  std::vector<Expression> spanning;
  spanning.reserve(conjuncts_.size());
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) {
      continue;
    }
    const uint64_t mask = conjunct_masks_[i];
    if ((mask & ~union_mask) != 0) {
      continue;
    }
    if (mask == 0) {
      continue;
    }
    // A conjunct whose relations sit entirely on one side belongs to that
    // side's scan filter, not to the join condition. This deliberately
    // includes one-relation self-equalities such as `t.a = t.a`: they keep
    // their NULL/NaN-rejecting semantics on the scan group, while claiming
    // them here would only assert a degenerate (single-name) equivalence
    // that logical-property inference ignores anyway.
    if ((mask & ~left.relation_mask) == 0) {
      continue;
    }
    if ((mask & ~right.relation_mask) == 0) {
      continue;
    }
    spanning.push_back(conjuncts_[i]);
  }
  if (spanning.empty()) {
    return nullptr;
  }
  return CanonicalizeConjuncts(CombineConjuncts(spanning));
}

// Chooses the first relation whose singleton cut is crossed by a conjunct so
// the initial join tree avoids cross products whenever the subgraph is
// connected (Phase 7 pruning also applies to memo construction).
namespace rule_detail {
namespace {
std::pair<std::vector<std::string>, std::vector<std::string>> ConnectedSplit(
    const Memo& memo, const std::vector<std::string>& relations) {
  const uint64_t within = memo.RelationMask(relations);
  const bool connected = memo.InducedSubgraphConnected(within);
  for (const std::string& pivot : relations) {
    const uint64_t pivot_mask = memo.RelationMask({pivot});
    if (!memo.CutConnected(pivot_mask, within)) {
      continue;
    }
    if (connected && !memo.InducedSubgraphConnected(within & ~pivot_mask)) {
      continue;
    }
    std::vector<std::string> left{pivot};
    std::vector<std::string> right;
    right.reserve(relations.size() - 1);
    for (const std::string& relation : relations) {
      if (relation != pivot) {
        right.push_back(relation);
      }
    }
    return {std::move(left), std::move(right)};
  }
  std::vector<std::string> left{relations.front()};
  std::vector<std::string> right(relations.begin() + 1, relations.end());
  return {std::move(left), std::move(right)};
}
}  // namespace
}  // namespace rule_detail

LogicalExpression Memo::NewJoin(GroupId left, GroupId right,
                                const Expression& inherited_condition) const {
  LogicalExpression join{.operation = LogicalOperator::kJoin,
                         .children = {left, right}};
  const Expression condition = inherited_condition
                                   ? CanonicalizeConjuncts(inherited_condition)
                                   : JoinConditionFor(Get(left), Get(right));
  if (condition) {
    join.predicate = condition;
  }
  return join;
}

LogicalExpression Memo::NewOuterJoin(GroupId left, GroupId right,
                                     Expression on_condition,
                                     uint8_t join_type) {
  LogicalExpression join{.operation = LogicalOperator::kOuterJoin,
                         .children = {left, right}};
  if (on_condition) {
    join.predicate = std::move(on_condition);
  }
  join.join_type = join_type;
  return join;
}

bool Memo::MergeScanFilter(GroupId group, const Expression& predicate) {
  Group& target = Get(group);
  if (target.sample_barrier) {
    return false;
  }
  if (target.relations.size() != 1) {
    // A filter transfer is an opportunistic rewrite, not a query-level
    // operation: aborting here would turn an unexpected group shape into a
    // process crash across a Status boundary. Skip the transfer and return
    // false so callers do not copy unfiltered scan alternatives into `group`.
    LOG(WARN) << "MergeScanFilter: expected a single-relation group, got "
              << target.relations.size() << " (tag=" << target.tag << ")";
    return false;
  }
  const Expression next = CanonicalizeConjuncts(
      target.filter
          ? BinaryExpressionExp(target.filter, BinaryOperation::kAnd, predicate)
          : predicate);
  if ((!target.filter && !next) ||
      (target.filter && next &&
       ExpressionIdentity(target.filter) == ExpressionIdentity(next))) {
    return true;
  }
  target.filter = next;
  // Adding a predicate to the scan filter changes what this group proves
  // (IS NOT NULL / equality conjuncts); stale logical properties would keep
  // an older uniqueness or not-null verdict. Mirror AddExpression's
  // invalidation so DeriveLogicalProperties rebuilds and notifies dependents.
  target.logical_properties_expression_count.reset();
  target.logical_properties_stale = true;
  ++revision_;
  touched_groups_.push_back(group);
  DeriveLogicalProperties(group);
  return true;
}

bool Memo::CutConnected(uint64_t left_mask, uint64_t within_mask) const {
  const uint64_t right_mask = within_mask & ~left_mask;
  if (left_mask == 0 || right_mask == 0) {
    return false;
  }
  for (size_t i = 0; i < conjunct_masks_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) {
      continue;
    }
    const uint64_t mask = conjunct_masks_[i];
    if ((mask & left_mask) != 0 && (mask & right_mask) != 0 &&
        (mask & ~within_mask) == 0) {
      return true;
    }
  }
  return false;
}

bool Memo::JoinGraphDisconnected() const { return !JoinGraphConnected(); }

bool Memo::JoinGraphConnected() const {
  uint64_t all_relations = 0;
  for (const auto& [relation, index] : relation_index_) {
    (void)relation;
    all_relations |= uint64_t{1} << index;
  }
  return all_relations != 0 && InducedSubgraphConnected(all_relations);
}

bool Memo::HasColumnEqualityConjunct() const {
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    if (i >= conjunct_masks_.size() || (conjunct_root_only_[i] != 0U) ||
        std::popcount(conjunct_masks_[i]) < 2 || !conjuncts_[i] ||
        conjuncts_[i]->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjuncts_[i]->AsBinaryExpression();
    if ((binary.Op() == BinaryOperation::kEquals ||
         binary.Op() == BinaryOperation::kIsNotDistinctFrom) &&
        binary.Left()->Type() == TypeTag::kColumnValue &&
        binary.Right()->Type() == TypeTag::kColumnValue) {
      return true;
    }
  }
  return false;
}

uint64_t Memo::NeighborBits(uint64_t subset, uint64_t within) const {
  if (subset == 0 || within == 0) {
    return 0;
  }
  uint64_t neighbors = 0;
  for (size_t i = 0; i < conjunct_masks_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) {
      continue;
    }
    const uint64_t mask = conjunct_masks_[i];
    if (std::popcount(mask) < 2 || (mask & subset) == 0) {
      continue;
    }
    neighbors |= mask & within & ~subset;
  }
  return neighbors;
}

bool Memo::InducedSubgraphConnected(uint64_t within) const {
  if (within == 0) {
    return false;
  }
  if (std::popcount(within) <= 1) {
    return true;
  }
  const uint64_t start = within & (~within + 1);
  uint64_t seen = start;
  uint64_t frontier = start;
  while (frontier != 0) {
    frontier = NeighborBits(frontier, within) & ~seen;
    seen |= frontier;
  }
  return seen == within;
}

bool Memo::ClaimJoinEnumeration(GroupId group) {
  if (join_enumerated_.size() < groups_.size()) {
    join_enumerated_.resize(groups_.size());
  }
  if (group >= join_enumerated_.size() || join_enumerated_[group] != 0) {
    return false;
  }
  join_enumerated_[group] = 1;
  return true;
}

std::vector<GroupId> Memo::DrainTouchedGroups() {
  std::vector<GroupId> touched;
  std::swap(touched, touched_groups_);
  return touched;
}

StatusOr<GroupId> Memo::TryEnsureGroup(
    std::vector<std::string>
        relations) {  // NOLINT(misc-no-recursion) // Cascades memo construction
                      // recurses over join operands by design; relation count
                      // is bounded (kMaxJoinEnumerationRelations).
  relations = Normalize(std::move(relations));
  if (relations.empty()) {
    return StatusError(StatusCode::kInvalidArgument, "empty memo group");
  }
  const std::string key = GroupKey(relations);
  if (const auto found = groups_by_key_.find(key);
      found != groups_by_key_.end()) {
    return found->second;
  }

  ASSIGN_OR_RETURN(uint64_t, mask, TryRelationMask(relations));
  const GroupId id = groups_.size();
  groups_by_key_.emplace(key, id);
  groups_.push_back(Group{.id = id,
                          .relations = relations,
                          .expressions = {},
                          .filter = nullptr,
                          .relation_mask = mask,
                          .tag = "",
                          .logical_properties = {}});
  if (relations.size() == 1) {
    groups_.back().filter = ScanFilterFor(groups_.back());
    RETURN_IF_FAIL(
        TryAddExpression(id,
                         LogicalExpression{.operation = LogicalOperator::kScan,
                                           .table = relations.front()})
            .GetStatus());
    return id;
  }

  auto [left, right] = relations.size() > kMaxJoinEnumerationRelations
                           ? GreedyConnectedSplit(*this, relations)
                           : ConnectedSplit(*this, relations);
  ASSIGN_OR_RETURN(GroupId, left_group, TryEnsureGroup(std::move(left)));
  ASSIGN_OR_RETURN(GroupId, right_group, TryEnsureGroup(std::move(right)));
  RETURN_IF_FAIL(
      TryAddExpression(id, NewJoin(left_group, right_group)).GetStatus());
  return id;
}

GroupId Memo::EnsureGroup(std::vector<std::string> relations) {
  StatusOr<GroupId> ensured = TryEnsureGroup(std::move(relations));
  if (!ensured.HasValue()) {
    LOG(WARN) << "Memo::EnsureGroup: " << ensured.GetStatus().GetMessage();
    return kInvalidGroup;
  }
  return ensured.Value();
}

GroupId Memo::EnsureDerivedGroup(const std::vector<std::string>& relations,
                                 std::string_view tag) {
  const std::vector<std::string> normalized = Normalize(relations);
  std::string key(tag);
  key.push_back('|');
  key.append(GroupKey(normalized));
  if (const auto found = groups_by_key_.find(key);
      found != groups_by_key_.end()) {
    return found->second;
  }
  const GroupId id = groups_.size();
  groups_by_key_.emplace(std::move(key), id);
  groups_.push_back(Group{.id = id,
                          .relations = normalized,
                          .expressions = {},
                          .filter = nullptr,
                          .relation_mask = RelationMask(normalized),
                          .tag = std::string(tag),
                          .logical_properties = {}});
  return id;
}

StatusOr<bool> Memo::TryAddExpression(GroupId group,
                                      LogicalExpression expression) {
  if (group >= groups_.size()) {
    return StatusError(StatusCode::kInvalidArgument, "memo group out of range");
  }
  Group& target = groups_[group];
  // Normalize an engaged-but-null predicate (Expression{} is a null
  // shared_ptr) to nullopt: callers only test has_value() / operator bool,
  // so an optional holding a null handle dereferences as null downstream
  // (SIGSEGV in Fingerprint and rule bodies).
  if (expression.predicate.has_value() && !*expression.predicate) {
    expression.predicate.reset();
  }
  // Physical aggregation accepts the legacy partition_by spelling as a
  // grouping-key list. Canonicalize it before properties, fingerprints and
  // logical rewrites inspect the node; otherwise they mistake it for a scalar
  // aggregate (and may manufacture an invalid empty projection). For the
  // legacy spelling (partition_by only), that list is moved into
  // grouping_sets and partition_by becomes empty. When both spellings are
  // supplied, grouping_sets is authoritative for grouping and partition_by
  // is kept as the supplied partitioning metadata.
  if (expression.operation == LogicalOperator::kAggregation &&
      expression.grouping_sets.empty() && !expression.partition_by.empty()) {
    expression.grouping_sets = std::move(expression.partition_by);
  }
  const auto has_valid_group = [&](GroupId id) { return id < groups_.size(); };
  switch (expression.operation) {
    case LogicalOperator::kScan: {
      const auto scans_relation = [&](const std::string& rel) {
        if (rel == expression.table) {
          return true;
        }
        const auto found = table_schemas_.find(rel);
        return found != table_schemas_.end() &&
               found->second.Name() == expression.table;
      };
      if (expression.table.empty() || !expression.children.empty() ||
          expression.predicate ||
          !std::ranges::all_of(target.relations, scans_relation)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "scan does not belong to memo group");
      }
    } break;
    case LogicalOperator::kValues:
    case LogicalOperator::kDummyScan:
    case LogicalOperator::kRelational:
      break;
    case LogicalOperator::kJoin:
    case LogicalOperator::kOuterJoin:
    case LogicalOperator::kCrossJoin:
    case LogicalOperator::kApply: {
      if (expression.children.size() == 1) {
        if (expression.children[0] == target.id) {
          return StatusError(StatusCode::kInvalidArgument,
                             "logical operator references its own group");
        }
        if (!has_valid_group(expression.children[0])) {
          return StatusError(StatusCode::kInvalidArgument,
                             "apply child group out of range");
        }
        break;
      }
      if (expression.children.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "apply must have one or two child groups");
      }
      if (!has_valid_group(expression.children[0]) ||
          !has_valid_group(expression.children[1])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "apply child group out of range");
      }
      const Group& left = groups_[expression.children[0]];
      const Group& right = groups_[expression.children[1]];
      const bool exact_masks =
          left.relation_mask != 0 && right.relation_mask != 0 &&
          target.relation_mask != 0 &&
          static_cast<size_t>(std::popcount(left.relation_mask)) ==
              left.relations.size() &&
          static_cast<size_t>(std::popcount(right.relation_mask)) ==
              right.relations.size() &&
          static_cast<size_t>(std::popcount(target.relation_mask)) ==
              target.relations.size();
      if (exact_masks) {
        if ((left.relation_mask & right.relation_mask) != 0 ||
            (left.relation_mask | right.relation_mask) !=
                target.relation_mask) {
          return StatusError(StatusCode::kInvalidArgument,
                             "apply children are not equivalent to group");
        }
      } else {
        std::vector<std::string> intersection;
        std::ranges::set_intersection(left.relations, right.relations,
                                      std::back_inserter(intersection));
        if (!intersection.empty() ||
            UnionRelations(left.relations, right.relations) !=
                target.relations) {
          return StatusError(StatusCode::kInvalidArgument,
                             "apply children are not equivalent to group");
        }
      }
      break;
    }
    case LogicalOperator::kRecursiveCte: {
      if (expression.children.empty() || expression.children.size() == 1) {
        if (!expression.children.empty() &&
            !has_valid_group(expression.children[0])) {
          return StatusError(StatusCode::kInvalidArgument,
                             "recursive cte child group out of range");
        }
        break;
      }
      if (expression.children.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "recursive cte must have at most two child groups");
      }
      if (!has_valid_group(expression.children[0]) ||
          !has_valid_group(expression.children[1])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "recursive cte child group out of range");
      }
      const Group& left = groups_[expression.children[0]];
      const Group& right = groups_[expression.children[1]];
      const bool exact_masks =
          left.relation_mask != 0 && right.relation_mask != 0 &&
          target.relation_mask != 0 &&
          static_cast<size_t>(std::popcount(left.relation_mask)) ==
              left.relations.size() &&
          static_cast<size_t>(std::popcount(right.relation_mask)) ==
              right.relations.size() &&
          static_cast<size_t>(std::popcount(target.relation_mask)) ==
              target.relations.size();
      bool mismatch = false;
      if (exact_masks) {
        mismatch =
            (left.relation_mask & right.relation_mask) != 0 ||
            (left.relation_mask | right.relation_mask) != target.relation_mask;
      } else {
        std::vector<std::string> intersection;
        std::ranges::set_intersection(left.relations, right.relations,
                                      std::back_inserter(intersection));
        mismatch =
            !intersection.empty() ||
            UnionRelations(left.relations, right.relations) != target.relations;
      }
      if (mismatch && target.tag.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "join children are not equivalent to group");
      }
      break;
    }
    case LogicalOperator::kSemiJoin:
    case LogicalOperator::kAntiJoin: {
      if (expression.children.size() != 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "semi/anti join must have two child groups");
      }
      if (!has_valid_group(expression.children[0]) ||
          !has_valid_group(expression.children[1])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "semi/anti join child group out of range");
      }
      const Group& left = groups_[expression.children[0]];
      const Group& right = groups_[expression.children[1]];
      const bool exact_masks =
          left.relation_mask != 0 && right.relation_mask != 0 &&
          target.relation_mask != 0 &&
          static_cast<size_t>(std::popcount(left.relation_mask)) ==
              left.relations.size() &&
          static_cast<size_t>(std::popcount(right.relation_mask)) ==
              right.relations.size() &&
          static_cast<size_t>(std::popcount(target.relation_mask)) ==
              target.relations.size();
      const bool equivalent =
          exact_masks ? (left.relation_mask == target.relation_mask ||
                         (left.relation_mask | right.relation_mask) ==
                             target.relation_mask)
                      : (left.relations == target.relations ||
                         UnionRelations(left.relations, right.relations) ==
                             target.relations);
      if (!equivalent) {
        return StatusError(StatusCode::kInvalidArgument,
                           "join children are not equivalent to group");
      }
      break;
    }
    case LogicalOperator::kUnion:
    case LogicalOperator::kUnionAll:
    case LogicalOperator::kIntersect:
    case LogicalOperator::kIntersectAll:
    case LogicalOperator::kExcept:
    case LogicalOperator::kExceptAll: {
      if (expression.children.size() < 2) {
        return StatusError(StatusCode::kInvalidArgument,
                           "set operation needs at least two children");
      }
      for (const GroupId child : expression.children) {
        if (!has_valid_group(child)) {
          return StatusError(StatusCode::kInvalidArgument,
                             "set operation child group out of range");
        }
      }
      bool exact_masks =
          target.relation_mask != 0 &&
          static_cast<size_t>(std::popcount(target.relation_mask)) ==
              target.relations.size();
      uint64_t combined_mask = 0;
      if (exact_masks) {
        for (const GroupId child : expression.children) {
          const Group& child_group = groups_[child];
          if (child_group.relation_mask == 0 ||
              static_cast<size_t>(std::popcount(child_group.relation_mask)) !=
                  child_group.relations.size()) {
            exact_masks = false;
            break;
          }
          combined_mask |= child_group.relation_mask;
        }
      }
      if (exact_masks) {
        if (combined_mask != target.relation_mask) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "set operation children are not equivalent to group");
        }
      } else {
        std::vector<std::string> relations;
        for (const GroupId child : expression.children) {
          relations = UnionRelations(relations, groups_[child].relations);
        }
        if (relations != target.relations) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "set operation children are not equivalent to group");
        }
      }
      break;
    }
    case LogicalOperator::kSelection:
    case LogicalOperator::kProjection:
    case LogicalOperator::kAggregation:
    case LogicalOperator::kSort:
    case LogicalOperator::kTopN:
    case LogicalOperator::kDistinct:
    case LogicalOperator::kLimit:
    case LogicalOperator::kEmpty:
    case LogicalOperator::kWindow:
    case LogicalOperator::kUnnest:
    case LogicalOperator::kSample: {
      if (expression.children.size() != 1) {
        return StatusError(StatusCode::kInvalidArgument,
                           "single-child logical operator");
      }
      if (expression.children[0] == group) {
        return StatusError(StatusCode::kInvalidArgument,
                           "logical operator references its own group");
      }
      if (!has_valid_group(expression.children[0])) {
        return StatusError(StatusCode::kInvalidArgument,
                           "single-child logical operator child out of range");
      }
      const Group& child_group = groups_[expression.children[0]];
      const auto& child_rels = child_group.relations;
      const bool exact_masks =
          child_group.relation_mask != 0 && target.relation_mask != 0 &&
          static_cast<size_t>(std::popcount(child_group.relation_mask)) ==
              child_rels.size() &&
          static_cast<size_t>(std::popcount(target.relation_mask)) ==
              target.relations.size();
      const bool same_relation_set =
          exact_masks
              ? (child_group.relation_mask == target.relation_mask)
              : (child_rels.size() == target.relations.size() &&
                 std::ranges::all_of(child_rels, [&](const std::string& rel) {
                   return std::ranges::find(target.relations, rel) !=
                          target.relations.end();
                 }));
      if (!same_relation_set) {
        return StatusError(StatusCode::kInvalidArgument,
                           "operator must preserve the group's relation set");
      }
      if (expression.operation == LogicalOperator::kSelection &&
          (!expression.predicate || !*expression.predicate)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "selection must carry a predicate");
      }
      if ((expression.operation == LogicalOperator::kProjection ||
           expression.operation == LogicalOperator::kAggregation) &&
          expression.target_list.empty()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "projection/aggregation needs a target list");
      }
      if ((expression.operation == LogicalOperator::kSort ||
           expression.operation == LogicalOperator::kTopN) &&
          (expression.target_list.empty() ||
           expression.target_list.size() != expression.sort_ascending.size())) {
        return StatusError(StatusCode::kInvalidArgument,
                           "sort needs one direction per key");
      }
      if (expression.operation == LogicalOperator::kTopN &&
          expression.limit_count == 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "top-n needs a finite limit");
      }
      break;
    }
  }
  // Duplicate rejection runs BEFORE the cap check counts against it, but a
  // rejected duplicate must not trip the degradation flag either:
  // mirrored associativity rotations re-derive existing expressions by
  // design and those retries have to stay free.
  // Index expressions in the group by their (operation, table, children) prefix
  // hash so duplicate lookup is O(1) expected time (OPT-16). Full Fingerprint()
  // is computed lazily only for prefix collisions so externally rebound
  // parameters or qualified columns cannot stale a cached string.
  const auto prefix_hash_of = [](const LogicalExpression& expr) {
    uint64_t h = 14695981039346656037ULL;
    const auto mix = [&](uint64_t value) {
      h ^= value;
      h *= 1099511628211ULL;
    };
    mix(static_cast<uint64_t>(expr.operation));
    mix(expr.table.size());
    for (unsigned char c : expr.table) {
      mix(c);
    }
    mix(expr.children.size());
    for (GroupId child : expr.children) {
      mix(child);
    }
    return h;
  };
  constexpr size_t kNoNextExpr = std::numeric_limits<size_t>::max();
  if (target.expr_bucket_next.size() != target.expressions.size()) {
    target.expr_bucket_head.clear();
    target.expr_bucket_next.assign(target.expressions.size(), kNoNextExpr);
    for (size_t i = 0; i < target.expressions.size(); ++i) {
      const uint64_t h = prefix_hash_of(target.expressions[i]);
      auto [it, inserted] = target.expr_bucket_head.emplace(h, i);
      if (!inserted) {
        target.expr_bucket_next[i] = it->second;
        it->second = i;
      }
    }
  }
  const uint64_t prefix_hash = prefix_hash_of(expression);
  std::optional<std::string> fingerprint;
  bool duplicate = false;
  if (const auto head = target.expr_bucket_head.find(prefix_hash);
      head != target.expr_bucket_head.end()) {
    for (size_t idx = head->second; idx != kNoNextExpr;
         idx = target.expr_bucket_next[idx]) {
      const auto& existing = target.expressions[idx];
      if (existing.operation != expression.operation ||
          existing.table != expression.table ||
          existing.children != expression.children) {
        continue;
      }
      if (!fingerprint) {
        fingerprint = expression.Fingerprint();
      }
      if (existing.Fingerprint() == *fingerprint) {
        duplicate = true;
        break;
      }
    }
  }
  if (!duplicate && target.expressions.size() >= expression_cap_) {
    if (!degraded_) {
      LOG(WARN) << "Cascades memo group " << group
                << " reached expression cap (" << expression_cap_
                << "); dropping additional alternatives";
    }
    degraded_ = true;
  }
  if (duplicate || target.expressions.size() >= expression_cap_) {
    return false;
  }
  if (target.logical_properties_expression_count != target.expressions.size()) {
    target.logical_properties_expression_count.reset();
    target.logical_properties_stale = true;
  }
  for (const GroupId child : expression.children) {
    if (child >= groups_.size() || child == group) {
      continue;
    }
    auto& dependents = groups_[child].logical_property_dependents;
    if (std::ranges::find(dependents, group) == dependents.end()) {
      dependents.push_back(group);
    }
  }
  const size_t new_index = target.expressions.size();
  target.expressions.PushBack(std::move(expression));
  auto [bucket_it, inserted] =
      target.expr_bucket_head.emplace(prefix_hash, new_index);
  if (inserted) {
    target.expr_bucket_next.push_back(kNoNextExpr);
  } else {
    target.expr_bucket_next.push_back(bucket_it->second);
    bucket_it->second = new_index;
  }
  ++revision_;
  touched_groups_.push_back(group);
  DeriveLogicalProperties(group);
  return true;
}

bool Memo::AddExpression(GroupId group, LogicalExpression expression) {
  StatusOr<bool> added = TryAddExpression(group, std::move(expression));
  if (!added.HasValue()) {
    LOG(WARN) << "Memo::AddExpression: " << added.GetStatus().GetMessage();
    return false;
  }
  return added.Value();
}

StatusOr<const Group*> Memo::TryGet(GroupId group) const {
  if (group >= groups_.size()) {
    return StatusError(StatusCode::kInvalidArgument, "memo group out of range");
  }
  return &groups_[group];
}

StatusOr<Group*> Memo::TryGet(GroupId group) {
  if (group >= groups_.size()) {
    return StatusError(StatusCode::kInvalidArgument, "memo group out of range");
  }
  return &groups_[group];
}

const Group& Memo::Get(GroupId group) const {
  if (group >= groups_.size()) {
    throw std::out_of_range("memo group out of range");
  }
  return groups_[group];
}

Group& Memo::Get(GroupId group) {
  if (group >= groups_.size()) {
    throw std::out_of_range("memo group out of range");
  }
  return groups_[group];
}

size_t Memo::ExpressionCount(GroupId group) const {
  return Get(group).expressions.size();
}

void Memo::Dump(std::ostream& out) const {
  for (const Group& group : groups_) {
    out << "group " << group.id << " relations={";
    for (size_t i = 0; i < group.relations.size(); ++i) {
      if (i > 0) {
        out << ",";
      }
      out << group.relations[i];
    }
    out << "}";
    if (!group.tag.empty()) {
      out << " tag=" << group.tag;
    }
    if (group.filter) {
      out << " filter=" << *group.filter;
    }
    out << " expressions=" << group.expressions.size() << "\n";
    for (const LogicalExpression& expression : group.expressions) {
      out << "  [" << expression.Fingerprint() << "]\n";
    }
  }
}

bool IsStrictOnRelations(const Expression& expr,
                         const std::vector<std::string>& relations) {
  return IsNullStrictWhere(
      expr,
      [&](const ColumnName& col) {
        return std::ranges::any_of(relations, [&](const std::string& rel) {
          return rel == col.schema;
        });
      },
      /*in_exp_is_strict=*/false);
}

bool ExpressionRejectsNullsOnRelations(
    const Expression& expr, const std::vector<std::string>& relations) {
  return ExpressionRejectsNullsWhere(
      expr,
      [&](const ColumnName& col) {
        return std::ranges::any_of(relations, [&](const std::string& rel) {
          return rel == col.schema;
        });
      },
      /*bare_column_rejects_null=*/false);
}

bool IsStrictOnColumn(const Expression& expr, const std::string& column_name) {
  return IsNullStrictWhere(
      expr,
      [&](const ColumnName& col) {
        return col.name == column_name || col.ToString() == column_name;
      },
      /*in_exp_is_strict=*/false);
}

bool ExpressionRejectsNullsOnColumn(const Expression& expr,
                                    const std::string& column_name) {
  return ExpressionRejectsNullsWhere(
      expr,
      [&](const ColumnName& col) {
        return col.name == column_name || col.ToString() == column_name;
      },
      /*bare_column_rejects_null=*/false);
}

namespace rule_detail {

namespace {
bool HasCanonicalStoredJoinPredicate(const Memo& memo, GroupId left,
                                     GroupId right,
                                     const LogicalExpression& expression) {
  const Expression stored =
      memo.JoinConditionFor(memo.Get(left), memo.Get(right));
  if (!expression.predicate || !*expression.predicate) {
    return !stored;
  }
  if (!stored) {
    return false;
  }
  return ExpressionIdentity(CanonicalizeConjuncts(*expression.predicate)) ==
         ExpressionIdentity(stored);
}
}  // namespace

// Partitions `group` into join pairs. Connected graphs use adjacency-driven
// DPHyp csg-cmp enumeration with F-component complement pruning (OPT-14) so
// chains visit O(n) states and stars visit O(n^2) states instead of scanning
// 2^(n-1) subsets, and cross-product splits are never materialized.
namespace {
void EnumerateJoinGroup(Memo& memo, GroupId group,
                        const LogicalExpression& expression) {
  const std::vector<std::string> relations = memo.Get(group).relations;
  const size_t n = relations.size();
  if (n < 3 || n >= std::numeric_limits<uint64_t>::digits) {
    // Keep bit shifts well-defined within 64-bit relation masks.
    return;
  }
  if (!HasCanonicalStoredJoinPredicate(memo, expression.children[0],
                                       expression.children[1], expression)) {
    return;
  }
  if (!memo.ClaimJoinEnumeration(group)) {
    return;
  }
  const uint64_t within = memo.Get(group).relation_mask;
  const bool connected = memo.InducedSubgraphConnected(within);
  constexpr size_t kMaxJoinEnumerationSubgroups = 512;
  const size_t total_rels = memo.RelationCount();
  const bool enforce_group_cap = total_rels > 12 && n < total_rels;
  if (!connected) {
    if (n > kMaxJoinEnumerationRelations ||
        (enforce_group_cap &&
         memo.GroupCount() >= kMaxJoinEnumerationSubgroups)) {
      // Disconnected graphs above 16 relations (or bounded subgroups of large
      // graphs) keep the greedy seed split plus its commuted orientation
      // without triggering associativity blow-up.
      memo.AddExpression(
          group, memo.NewJoin(expression.children[1], expression.children[0]));
      return;
    }
    const bool prune_open_cuts = !memo.JoinGraphDisconnected();
    const uint64_t limit = uint64_t{1} << n;
    std::vector<uint64_t> global_bit(n);
    for (size_t i = 0; i < n; ++i) {
      global_bit[i] = memo.RelationMask({relations[i]});
    }
    size_t emitted_pairs = 0;
    constexpr size_t kMaxDisconnectedPairs = 2048;
    for (uint64_t local = 1;
         local + 1 < limit && emitted_pairs < kMaxDisconnectedPairs; ++local) {
      if (enforce_group_cap &&
          memo.GroupCount() >= kMaxJoinEnumerationSubgroups) {
        break;
      }
      if ((local & 1U) == 0) {
        continue;
      }
      uint64_t left_global = 0;
      std::vector<std::string> left;
      std::vector<std::string> right;
      left.reserve(n);
      right.reserve(n);
      for (size_t i = 0; i < n; ++i) {
        if (((local >> i) & 1U) != 0) {
          left_global |= global_bit[i];
          left.push_back(relations[i]);
        } else {
          right.push_back(relations[i]);
        }
      }
      if (prune_open_cuts && !memo.CutConnected(left_global, within)) {
        continue;
      }
      const GroupId left_group = memo.EnsureGroup(std::move(left));
      const GroupId right_group = memo.EnsureGroup(std::move(right));
      memo.AddExpression(group, memo.NewJoin(left_group, right_group));
      memo.AddExpression(group, memo.NewJoin(right_group, left_group));
      ++emitted_pairs;
    }
    return;
  }

  // Connected subgraph: precompute exact local primal adjacency matching
  // Memo::NeighborBits(node, within), then run iterative DPHyp csg-cmp
  // search with F-component complement pruning.
  // Because SearchEngine::Explore visits descendants bottom-up, bound subgroup
  // proliferation on >12-relation graphs (e.g. 20-table stars) while always
  // letting the top-level join group enumerate its direct connected cuts.
  if (enforce_group_cap && memo.GroupCount() >= kMaxJoinEnumerationSubgroups) {
    memo.AddExpression(
        group, memo.NewJoin(expression.children[1], expression.children[0]));
    return;
  }
  std::array<uint64_t, 64> global_bit{};
  for (size_t i = 0; i < n; ++i) {
    global_bit[i] = memo.RelationMask({relations[i]});
  }
  std::array<uint64_t, 64> adjacent{};
  for (size_t a = 0; a < n; ++a) {
    const uint64_t neighbors = memo.NeighborBits(global_bit[a], within);
    for (size_t b = a + 1; b < n; ++b) {
      if ((neighbors & global_bit[b]) != 0) {
        adjacent[a] |= uint64_t{1} << b;
        adjacent[b] |= uint64_t{1} << a;
      }
    }
  }
  struct DphypFrame {
    uint64_t s_mask;
    uint64_t f_mask;
    bool emit_self;
  };
  std::vector<DphypFrame> stack;
  stack.reserve(n * 2);
  stack.push_back({uint64_t{1}, 0, true});
  const uint64_t full_mask = (uint64_t{1} << n) - 1;
  const size_t max_pairs = n <= kMaxJoinEnumerationRelations ? 2048 : 256;
  size_t emitted_pairs = 0;
  while (!stack.empty() && emitted_pairs < max_pairs) {
    if (enforce_group_cap &&
        memo.GroupCount() >= kMaxJoinEnumerationSubgroups) {
      break;
    }
    const DphypFrame frame = stack.back();
    stack.pop_back();
    const uint64_t s_mask = frame.s_mask;
    const uint64_t f_mask = frame.f_mask;
    const uint64_t r_mask = full_mask & ~s_mask;
    if (r_mask == 0) {
      continue;
    }
    const uint64_t seed_source = f_mask != 0 ? f_mask : r_mask;
    const uint64_t seed = seed_source & (~seed_source + 1);
    uint64_t comp = seed;
    uint64_t bfs = seed;
    while (bfs != 0) {
      uint64_t next = 0;
      while (bfs != 0) {
        const auto u = static_cast<size_t>(std::countr_zero(bfs));
        next |= adjacent[u];
        bfs &= bfs - 1;
      }
      bfs = next & r_mask & ~comp;
      comp |= bfs;
    }
    // Committed complement vertices in f_mask already span multiple components
    // of G[r_mask]; growing s_mask further can never reconnect them.
    if ((f_mask & ~comp) != 0) {
      continue;
    }
    if (frame.emit_self && comp == r_mask) {
      std::vector<std::string> left;
      std::vector<std::string> right;
      const auto left_count = static_cast<size_t>(std::popcount(s_mask));
      left.reserve(left_count);
      right.reserve(n - left_count);
      for (size_t i = 0; i < n; ++i) {
        if (((s_mask >> i) & 1U) != 0) {
          left.push_back(relations[i]);
        } else {
          right.push_back(relations[i]);
        }
      }
      const GroupId left_group = memo.EnsureGroup(std::move(left));
      const GroupId right_group = memo.EnsureGroup(std::move(right));
      memo.AddExpression(group, memo.NewJoin(left_group, right_group));
      memo.AddExpression(group, memo.NewJoin(right_group, left_group));
      ++emitted_pairs;
      if (emitted_pairs >= max_pairs ||
          (enforce_group_cap &&
           memo.GroupCount() >= kMaxJoinEnumerationSubgroups)) {
        break;
      }
    }
    uint64_t s_neighbors = 0;
    uint64_t s_bits = s_mask;
    while (s_bits != 0) {
      const auto u = static_cast<size_t>(std::countr_zero(s_bits));
      s_neighbors |= adjacent[u];
      s_bits &= s_bits - 1;
    }
    const uint64_t frontier = s_neighbors & r_mask & ~f_mask;
    if (frontier == 0) {
      continue;
    }
    // Vertices outside comp cannot belong to any connected complement
    // containing f_mask, so any adjacent vertex in `other` is forced into S.
    const uint64_t other = r_mask & ~comp;
    if (f_mask != 0 && other != 0) {
      const uint64_t forced = frontier & other;
      if (forced != 0) {
        const uint64_t v = forced & (~forced + 1);
        if ((s_mask | v) != full_mask) {
          stack.push_back({s_mask | v, f_mask, true});
        }
        continue;
      }
    }
    const uint64_t v = frontier & (~frontier + 1);
    stack.push_back({s_mask, f_mask | v, false});
    if ((s_mask | v) != full_mask) {
      stack.push_back({s_mask | v, f_mask, true});
    }
  }
  memo.AddExpression(
      group, memo.NewJoin(expression.children[1], expression.children[0]));
}
}  // namespace

// The safe exception for Limit under Window (window下のLIMITの
// 安全な例外は下記条件で実装済み).  A window emits its rows in child order (the
// evaluator appends computed values per original index), so Limit(k) over a
// window keeps exactly the first k child rows.  Moving the limit below the
// window keeps those same rows but computes their values over truncated
// partitions; the values survive that when every value-determining row of a
// survivor sits at or before it in partition order (backward-only frames,
// prefix-counting ranking calls) AND truncation can only remove later rows (the
// child emits rows in partition order).  The helpers below encode each half.

// Length-prefixed spec signature of one window call (raw separators collide
// when a key's own text contains them, mirroring the window-layer grouping in
// optimizer.cpp).  The spec covers PARTITION BY, ORDER BY, the frame and its
// exclusion; per-call NULLS modifiers live in the gate's identity instead.
//
// The frame is part of the spec. The limit-prefix rules feed this signature
// into derived-group tags; two calls sharing PARTITION BY / ORDER BY but with
// different ROWS/RANGE bounds would otherwise share one tag, landing
// semantically different windows in the same memo group ("one group, one
// meaning") even though the gate describes mixed specs as unsupported.
namespace {
std::string WindowSpecSignature(const WindowFunctionCallExpression& call) {
  std::string signature = std::to_string(call.partition_by.size()) + ":";
  for (const Expression& key : call.partition_by) {
    const std::string text = key ? key->ToString() : std::string("<null>");
    signature += std::to_string(text.size()) + "/" + text + ";";
  }
  signature += std::to_string(call.order_by.size()) + ":";
  for (const WindowOrderTerm& term : call.order_by) {
    const std::string text =
        term.expression ? term.expression->ToString() : std::string("<null>");
    signature += std::to_string(text.size()) + "/" + text + "/a";
    signature += term.ascending ? "1" : "0";
    signature += "/n";
    signature += !term.nulls_first.has_value()
                     ? "d"
                     : (term.nulls_first.value() ? "1" : "0");
    signature += ";";
  }
  // Frame specification: presence, unit, both bounds (kind + length-prefixed
  // offset text) and exclusion all change a window's meaning even when its
  // partition/order keys are identical. The NULLS RESPECT/IGNORE modifiers
  // are deliberately NOT part of this shared spec: one Window may legally
  // mix calls that differ only in NULLS handling, and the gate keeps them
  // apart in its per-call identity instead (see WindowPrefixGate).
  signature += "frame:";
  signature += call.has_frame ? "1:" : "0:";
  signature += std::to_string(static_cast<int>(call.frame_unit)) + ":";
  const auto append_bound = [&signature](const WindowFrameBound& bound) {
    signature += std::to_string(static_cast<int>(bound.type)) + "/";
    const std::string text =
        bound.offset ? bound.offset->ToString() : std::string("<null>");
    signature += std::to_string(text.size()) + "/" + text + ";";
  };
  append_bound(call.frame_start);
  append_bound(call.frame_end);
  signature += std::to_string(static_cast<int>(call.exclusion)) + ":";
  return signature;
}
}  // namespace

// Does this call keep producing the same value for a row after some of its
// partition's later rows were truncated away?
namespace {
bool WindowValueStableUnderTruncation(
    const WindowFunctionCallExpression& call) {
  // Function names are query identifiers: normalise case before the lookup
  // so a lower-case `lag` built by a rule (or supplied by a non-SQL producer)
  // is recognised too. The recognised set is closed, so an unexpected alias
  // cannot be promoted to stable by case folding.
  const std::string function = AsciiToUpper(call.function);
  // Ranking values are prefix counts in partition order: ROW_NUMBER numbers
  // the rows 1..m, RANK counts strictly smaller keys (+1), DENSE_RANK counts
  // key groups.  LAG likewise reads only rows at or before the current row,
  // so removing a row strictly after a survivor in partition order cannot
  // change any of them for rows the truncation keeps.
  if (function == "ROW_NUMBER" || function == "RANK" ||
      function == "DENSE_RANK" || function == "LAG") {
    return true;
  }
  // These functions ignore ROWS bounds. Even an explicitly backward frame
  // cannot make their partition-size / positional result prefix-stable.
  if (function == "NTILE" || function == "PERCENT_RANK" ||
      function == "CUME_DIST" || function == "LEAD" ||
      function == "PERCENTILE_CONT" || function == "PERCENTILE_DISC") {
    return false;
  }
  // Every other call needs an explicit ROWS frame that starts and ends at or
  // before the current row: both bounds then read rows the survivor keeps.
  // The default frame (RANGE ... CURRENT ROW, peer-inclusive, or the whole
  // partition when there are no order keys), RANGE/GROUPS frames, calls that
  // need the partition size (NTILE, PERCENT_RANK, CUME_DIST) and forward
  // peering calls (LEAD) change value under truncation and stay excluded.
  if (!call.has_frame || call.frame_unit != WindowFrameUnit::kRows) {
    return false;
  }
  const auto reads_backward = [](WindowFrameBoundType type) {
    return type == WindowFrameBoundType::kUnboundedPreceding ||
           type == WindowFrameBoundType::kOffsetPreceding ||
           type == WindowFrameBoundType::kCurrentRow;
  };
  // The bound *type* alone is not enough: an OFFSET PRECEDING bound whose
  // offset is a bind variable (or any non-literal expression) can evaluate to
  // a negative number at execution time, turning a planned backward frame into
  // a forward one that reads rows after the truncation point.
  const auto stable_offset = [](const WindowFrameBound& bound) {
    if (bound.type != WindowFrameBoundType::kOffsetPreceding) {
      return true;
    }
    if (!bound.offset || bound.offset->Type() != TypeTag::kConstantValue ||
        ContainsParameterSlot(bound.offset)) {
      return false;
    }
    const Value& v = bound.offset->AsConstantValue().GetValue();
    return !v.IsNull() && v.type == ValueType::kInt64 && !v.IsUnsigned() &&
           v.value.int_value >= 0;
  };
  return reads_backward(call.frame_start.type) &&
         reads_backward(call.frame_end.type) &&
         stable_offset(call.frame_start) && stable_offset(call.frame_end);
}
}  // namespace

// Gate for the two limit-prefix window rules.  Returns nullopt when the
// window node cannot take the transform at all (non-call targets or calls
// with mixed specs); otherwise the shared spec, the shared order-term count
// (one call's count decides all of them) and whether all calls keep their
// values under truncation.
struct WindowPrefixGateResult {
  std::string spec;
  // Identity of the window *outputs* (function names, args and target
  // names).  `spec` captures PARTITION/ORDER plus the frame and its
  // modifiers, so two different window calls that agree on the spec but
  // compute different values would otherwise collide on the same derived
  // group and the parent Limit could pick the wrong window output.
  std::string identity;
  size_t order_terms{0};
  bool stable{true};
};
namespace {
std::optional<WindowPrefixGateResult> WindowPrefixGate(
    const LogicalExpression& window) {
  if (window.children.size() != 1 || window.target_list.empty()) {
    return std::nullopt;
  }
  WindowPrefixGateResult gate;
  for (const NamedExpression& target : window.target_list) {
    if (!target.expression ||
        target.expression->Type() != TypeTag::kWindowFunctionExp) {
      return std::nullopt;
    }
    const auto& call = target.expression->AsWindowFunctionCallExpression();
    const std::string spec = WindowSpecSignature(call);
    if (gate.spec.empty()) {
      gate.spec = spec;
      gate.order_terms = call.order_by.size();
    } else if (gate.spec != spec) {
      return std::nullopt;
    }
    // Length-prefix each component so distinct target sets cannot collide.
    gate.identity += std::to_string(target.name.size()) + "/" + target.name;
    // A printed form embeds the bound value of every ParameterSlot (and the
    // spelled form of literals); prepared plans rebound with other constants
    // would then land in different derived groups. ExpressionIdentity keeps
    // the identity structural and value-independent.
    const std::string expr = ExpressionIdentity(target.expression);
    gate.identity += "/" + std::to_string(expr.size()) + "/" + expr + ";";
    // NULLS RESPECT/IGNORE is per-call, not part of the shared frame spec:
    // record it here so a mixed-spec Window is still accepted while its
    // distinct outputs stay in separate derived groups.
    gate.identity += call.respect_nulls ? "/R" : "/r";
    gate.identity += call.ignore_nulls ? "/I" : "/i";
    if (!WindowValueStableUnderTruncation(call)) {
      gate.stable = false;
    }
  }
  return gate;
}
}  // namespace

// The call-level spec/identity above does not cover the Window node's own
// output schema or its PARTITION BY list. Two Windows with identical calls can
// still publish different columns or partition rows differently, so both must
// be part of the derived-group tag (length-prefixed to avoid collisions).
namespace {
std::string WindowNodeIdentity(const LogicalExpression& window) {
  std::string out = "out:";
  AppendInteger(out, window.output_schema.ColumnCount());
  for (size_t i = 0; i < window.output_schema.ColumnCount(); ++i) {
    const auto& column = window.output_schema.GetColumn(i);
    const std::string text =
        column.Name().ToString() + ':' +
        std::to_string(static_cast<int>(column.Type())) + ':' +
        std::to_string(static_cast<int>(column.GetConstraint().ctype)) + ':' +
        (column.IsNotNull() ? "1" : "0");
    AppendInteger(out, text.size());
    out.push_back('/');
    out.append(text);
  }
  out += ":pb:";
  AppendInteger(out, window.partition_by.size());
  for (const Expression& key : window.partition_by) {
    const std::string text =
        key ? ExpressionIdentity(key) : std::string("<null>");
    AppendInteger(out, text.size());
    out.push_back('/');
    out.append(text);
  }
  return out;
}
}  // namespace

// Any window reachable below the window's child group: the transform only
// cuts rows between the bound window and its child, so a deeper window
// feeding this one would see a truncated input without having the same
// proof made for it — refuse (the gate can learn to recurse later).
namespace {
bool ReachableChildHasWindow(const Memo& memo, GroupId start) {
  // CTE expansion can build a very deep memo. Bound the walk so the
  // reachability probe cannot consume unbounded time/space; on overflow
  // answer "yes" (refuse the rewrite) rather than risk truncating a row
  // stream that a deeper window relies on.
  constexpr size_t kMaxVisitedGroups = 4096;
  std::vector<char> seen(memo.GroupCount(), 0);
  std::vector<GroupId> pending{start};
  size_t visited = 0;
  while (!pending.empty()) {
    const GroupId next = pending.back();
    pending.pop_back();
    if (static_cast<size_t>(next) >= seen.size() || (seen[next] != 0)) {
      continue;
    }
    seen[next] = 1;
    if (++visited > kMaxVisitedGroups) {
      return true;
    }
    for (const LogicalExpression& expression : memo.Get(next).expressions) {
      if (expression.operation == LogicalOperator::kWindow) {
        return true;
      }
      pending.insert(pending.end(), expression.children.begin(),
                     expression.children.end());
    }
  }
  return false;
}
}  // namespace

// Does a sort node implement exactly the window spec's emitted order (the
// partition keys as a contiguous prefix — grouping only needs contiguity,
// so their sort flags are free — followed by the order terms with their
// exact ascending and NULLS placement)?
namespace {
bool SortDeliversWindowSpec(const LogicalExpression& sort,
                            const WindowFunctionCallExpression& call) {
  if (sort.target_list.size() != sort.sort_ascending.size() ||
      sort.target_list.size() !=
          call.partition_by.size() + call.order_by.size()) {
    return false;
  }
  for (size_t i = 0; i < call.partition_by.size(); ++i) {
    const Expression& part = call.partition_by[i];
    const std::string text = part ? part->ToString() : std::string("<null>");
    if (!sort.target_list[i].expression ||
        sort.target_list[i].expression->ToString() != text) {
      return false;
    }
  }
  for (size_t j = 0; j < call.order_by.size(); ++j) {
    const WindowOrderTerm& term = call.order_by[j];
    const size_t index = call.partition_by.size() + j;
    if (!term.expression || !sort.target_list[index].expression ||
        term.expression->ToString() !=
            sort.target_list[index].expression->ToString() ||
        term.ascending != sort.sort_ascending[index]) {
      return false;
    }
    // Engine default NULLS placement: NULLS FIRST on ascending, LAST on
    // descending; SortExecutor resolves an absent flag with the same rule
    // (sort.cpp: nulls_first = value_or(ascending)), so compare the
    // resolved values.
    const std::optional<bool> null_flag = index < sort.sort_nulls_first.size()
                                              ? sort.sort_nulls_first[index]
                                              : std::nullopt;
    if (term.nulls_first.value_or(term.ascending) !=
        null_flag.value_or(sort.sort_ascending[index])) {
      return false;
    }
  }
  return true;
}
}  // namespace

namespace {
constexpr bool IsIdempotentDistinctAggregateType(
    AggregationType type) noexcept {
  switch (type) {
    case AggregationType::kMin:
    case AggregationType::kMax:
    case AggregationType::kLogicalAnd:
    case AggregationType::kLogicalOr:
    case AggregationType::kBitAnd:
    case AggregationType::kBitOr:
      return true;
    default:
      return false;
  }
}
}  // namespace

bool IsMultiplicityInsensitiveAggregate(const AggregateExpression& agg) {
  if (agg.NeedsGroupContext() || !agg.InnerGroupBy().empty()) {
    return false;
  }
  if (IsIdempotentDistinctAggregateType(agg.GetType())) {
    return true;
  }
  return agg.Distinct() && agg.Child() != nullptr &&
         (agg.GetType() == AggregationType::kCount ||
          agg.GetType() == AggregationType::kSum ||
          agg.GetType() == AggregationType::kAvg);
}

Expression StripRedundantDistinctInExpr(  // NOLINT(misc-no-recursion)
    const Expression& expr, bool* changed) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if (agg.Distinct() && !agg.NeedsGroupContext() &&
        IsIdempotentDistinctAggregateType(agg.GetType())) {
      *changed = true;
      return CloneAggregate(agg, /*distinct=*/false);
    }
    return expr;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kQueryExp) {
    return expr;
  }
  const std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  bool child_changed = false;
  std::vector<Expression> updated;
  updated.reserve(children.size());
  for (const Expression& child : children) {
    Expression next = StripRedundantDistinctInExpr(child, &child_changed);
    updated.push_back(std::move(next));
  }
  if (!child_changed) {
    return expr;
  }
  *changed = true;
  return WithExpressionChildren(expr, std::move(updated));
}

void CollectAggregatesAndValidate(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::vector<const AggregateExpression*>* out,
    bool* ok) {
  if (!expr || !*ok) {
    return;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kQueryExp) {
    *ok = false;
    return;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    out->push_back(&expr->AsAggregateExpression());
    return;
  }
  for (const Expression& child : ExpressionChildren(expr)) {
    CollectAggregatesAndValidate(child, out, ok);
  }
}

void CollectNonAggregateColumns(  // NOLINT(misc-no-recursion)
    const Expression& expr, std::vector<ColumnName>* cols, bool* ok) {
  if (!expr || !*ok) {
    return;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kQueryExp) {
    *ok = false;
    return;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    return;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    cols->push_back(expr->AsColumnValue().GetColumnName());
    return;
  }
  for (const Expression& child : ExpressionChildren(expr)) {
    CollectNonAggregateColumns(child, cols, ok);
  }
}

std::optional<Expression> ResolveHavingThroughOutputs(
    const Expression& expr,
    const std::vector<NamedExpression>& outputs) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    return expr;
  }
  if (expr->Type() == TypeTag::kWindowFunctionExp ||
      expr->Type() == TypeTag::kQueryExp) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    const ColumnName& column = expr->AsColumnValue().GetColumnName();
    for (const NamedExpression& output : outputs) {
      if (OutputMatchesColumn(output, column)) {
        return output.expression;
      }
    }
    return std::nullopt;
  }
  const std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  std::vector<Expression> rewritten;
  rewritten.reserve(children.size());
  for (const Expression& child : children) {
    std::optional<Expression> mapped =
        ResolveHavingThroughOutputs(child, outputs);
    if (!mapped) {
      return std::nullopt;
    }
    rewritten.push_back(std::move(*mapped));
  }
  return WithExpressionChildren(expr, std::move(rewritten));
}

namespace {
Expression SubstituteUnmatchedGroupAggregates(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (!expr) {
    return expr;
  }
  if (expr->Type() == TypeTag::kAggregateExp) {
    const auto& agg = expr->AsAggregateExpression();
    if (agg.GetType() == AggregationType::kCount) {
      return ConstantValueExp(Value(int64_t{0}));
    }
    return ColumnValueExp(ColumnName("__unmatched_having__", "val"));
  }
  const std::vector<Expression> children = ExpressionChildren(expr);
  if (children.empty()) {
    return expr;
  }
  std::vector<Expression> mapped;
  mapped.reserve(children.size());
  for (const Expression& child : children) {
    mapped.push_back(SubstituteUnmatchedGroupAggregates(child));
  }
  Expression rebuilt = WithExpressionChildren(expr, std::move(mapped));
  if (rebuilt && rebuilt->Type() == TypeTag::kBinaryExp) {
    const auto& bin = rebuilt->AsBinaryExpression();
    if (bin.Left() && bin.Right() &&
        bin.Left()->Type() == TypeTag::kConstantValue &&
        bin.Right()->Type() == TypeTag::kConstantValue) {
      const Value& lv = bin.Left()->AsConstantValue().GetValue();
      const Value& rv = bin.Right()->AsConstantValue().GetValue();
      if (!lv.IsNull() && !rv.IsNull() && lv.type == ValueType::kInt64 &&
          rv.type == ValueType::kInt64) {
        const int64_t l = lv.value.int_value;
        const int64_t r = rv.value.int_value;
        switch (bin.Op()) {
          case BinaryOperation::kEquals:
            return ConstantValueExp(Value(l == r));
          case BinaryOperation::kNotEquals:
            return ConstantValueExp(Value(l != r));
          case BinaryOperation::kLessThan:
            return ConstantValueExp(Value(l < r));
          case BinaryOperation::kLessThanEquals:
            return ConstantValueExp(Value(l <= r));
          case BinaryOperation::kGreaterThan:
            return ConstantValueExp(Value(l > r));
          case BinaryOperation::kGreaterThanEquals:
            return ConstantValueExp(Value(l >= r));
          default:
            break;
        }
      }
    }
  }
  return rebuilt;
}
}  // namespace

bool HavingConjunctRejectsUnmatchedGroup(const Expression& resolved_conjunct) {
  if (!resolved_conjunct) {
    return false;
  }
  const Expression probe =
      SubstituteUnmatchedGroupAggregates(resolved_conjunct);
  if (!probe) {
    return false;
  }
  if (probe->Type() == TypeTag::kConstantValue) {
    const Value& val = probe->AsConstantValue().GetValue();
    return val.IsNull() || !val.Truthy();
  }
  return ExpressionRejectsNullsOnRelations(probe, {"__unmatched_having__"});
}

std::optional<ValueType> ResolveMemoColumnType(const Memo& memo,
                                               const ColumnName& col) {
  if (col.schema.empty() || col.name.empty() || col.name == "*") {
    return std::nullopt;
  }
  const auto& schemas = memo.GetTableSchemas();
  const auto it = schemas.find(col.schema);
  if (it == schemas.end()) {
    return std::nullopt;
  }
  const int off = it->second.Offset(ColumnName("", col.name));
  if (off < 0) {
    return std::nullopt;
  }
  return it->second.GetColumn(static_cast<size_t>(off)).Type();
}

namespace {

bool PlannerComparisonTypesCompatible(const Memo& memo, const ColumnName& col,
                                      const Value& constant) {
  if (constant.type == ValueType::kStruct) {
    return false;
  }
  const std::optional<ValueType> col_type = ResolveMemoColumnType(memo, col);
  if (col_type.has_value() && *col_type == ValueType::kStruct) {
    return false;
  }
  if (constant.IsNull()) {
    return true;
  }
  if (!col_type.has_value()) {
    return true;
  }
  if (*col_type == constant.type) {
    if (constant.IsInterval()) {
      const auto& schemas = memo.GetTableSchemas();
      const auto it = schemas.find(col.schema);
      if (it != schemas.end()) {
        const int off = it->second.Offset(ColumnName("", col.name));
        if (off >= 0) {
          return it->second.GetColumn(static_cast<size_t>(off)).IsInterval();
        }
      }
    }
    return true;
  }
  const bool col_num =
      *col_type == ValueType::kInt64 || *col_type == ValueType::kDouble;
  const bool val_num =
      constant.type == ValueType::kInt64 || constant.type == ValueType::kDouble;
  return col_num && val_num && !constant.IsInterval();
}

bool SchemaFreePlannerExprSafe(  // NOLINT(misc-no-recursion)
    const Memo& memo, const Expression& expression) {
  if (!expression) {
    return false;
  }
  switch (expression->Type()) {
    case TypeTag::kConstantValue:
    case TypeTag::kColumnValue:
      return true;
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      if (unary.Op() == UnaryOperation::kIsNull ||
          unary.Op() == UnaryOperation::kIsNotNull) {
        return SchemaFreePlannerExprSafe(memo, unary.Child());
      }
      return false;
    }
    case TypeTag::kInExp: {
      const auto& in = expression->AsInExpression();
      if (!SchemaFreePlannerExprSafe(memo, in.child_)) {
        return false;
      }
      return std::ranges::all_of(in.list_, [&](const Expression& item) {
        if (!SchemaFreePlannerExprSafe(memo, item)) {
          return false;
        }
        return in.child_->Type() != TypeTag::kColumnValue ||
               item->Type() != TypeTag::kConstantValue ||
               PlannerComparisonTypesCompatible(
                   memo, in.child_->AsColumnValue().GetColumnName(),
                   item->AsConstantValue().GetValue());
      });
    }
    case TypeTag::kBinaryExp: {
      const auto& bin = expression->AsBinaryExpression();
      switch (bin.Op()) {
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
        case BinaryOperation::kXor:
          return SchemaFreePlannerExprSafe(memo, bin.Left()) &&
                 SchemaFreePlannerExprSafe(memo, bin.Right());
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
        case BinaryOperation::kIsDistinctFrom:
        case BinaryOperation::kIsNotDistinctFrom: {
          if (!SchemaFreePlannerExprSafe(memo, bin.Left()) ||
              !SchemaFreePlannerExprSafe(memo, bin.Right())) {
            return false;
          }
          if (bin.Left()->Type() == TypeTag::kConstantValue &&
              bin.Right()->Type() == TypeTag::kConstantValue) {
            return ExpressionCannotThrowForPlanner(expression);
          }
          if (bin.Left()->Type() == TypeTag::kColumnValue &&
              bin.Right()->Type() == TypeTag::kColumnValue) {
            const auto lt = ResolveMemoColumnType(
                memo, bin.Left()->AsColumnValue().GetColumnName());
            const auto rt = ResolveMemoColumnType(
                memo, bin.Right()->AsColumnValue().GetColumnName());
            if ((lt.has_value() && *lt == ValueType::kStruct) ||
                (rt.has_value() && *rt == ValueType::kStruct)) {
              return false;
            }
            const bool is_ordering_op =
                bin.Op() == BinaryOperation::kLessThan ||
                bin.Op() == BinaryOperation::kLessThanEquals ||
                bin.Op() == BinaryOperation::kGreaterThan ||
                bin.Op() == BinaryOperation::kGreaterThanEquals;
            if (is_ordering_op &&
                ((lt.has_value() && *lt == ValueType::kArray) ||
                 (rt.has_value() && *rt == ValueType::kArray))) {
              return false;
            }
            return !ColumnsProvenDifferentType(
                memo, bin.Left()->AsColumnValue().GetColumnName(),
                bin.Right()->AsColumnValue().GetColumnName());
          }
          if (bin.Left()->Type() == TypeTag::kColumnValue &&
              bin.Right()->Type() == TypeTag::kConstantValue) {
            return PlannerComparisonTypesCompatible(
                memo, bin.Left()->AsColumnValue().GetColumnName(),
                bin.Right()->AsConstantValue().GetValue());
          }
          if (bin.Right()->Type() == TypeTag::kColumnValue &&
              bin.Left()->Type() == TypeTag::kConstantValue) {
            return PlannerComparisonTypesCompatible(
                memo, bin.Right()->AsColumnValue().GetColumnName(),
                bin.Left()->AsConstantValue().GetValue());
          }
          return true;
        }
        default:
          return false;
      }
    }
    default:
      return false;
  }
}

}  // namespace

bool SafePlannerExpression(const Memo& memo, const Expression& expression) {
  if (!SafeToReduceEvaluationCount(expression)) {
    return false;
  }
  if (ExpressionCannotThrowForPlanner(expression)) {
    return true;
  }
  return SchemaFreePlannerExprSafe(memo, expression);
}

}  // namespace rule_detail

const RuleSet& RuleSet::Default() {
  static const RuleSet rules = [] {
    using namespace dsl;
    RuleSet built;
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (inner_join_comm_and_assoc_sound)
    built.Add(Rule(
        "join_enumeration", Join(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          EnumerateJoinGroup(memo, group, expression);
        },
        LogicalOperator::kJoin));
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (inner_join_comm_and_assoc_sound)
    built.Add(Rule(
        "join_commutativity", Join(Any("left"), Any("right")),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (memo.JoinEnumerationClaimed(group)) {
            return;
          }
          memo.AddExpression(
              group,
              memo.NewJoin(
                  expression.children[1], expression.children[0],
                  expression.predicate ? *expression.predicate : Expression{}));
        },
        LogicalOperator::kJoin));
    // Two complementary associativity rotations. They look redundant,
    // but the worklist applies each rule once per expression occurrence, so
    // neither direction alone sees every child-group state in time; together
    // they derive every join shape. Their overlapping OUTPUTS are duplicates
    // by fingerprint, and Memo::AddExpression rejects those for free (before
    // the cap), so the pair no longer pollutes the expression budget.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (inner_join_comm_and_assoc_sound)
    built.Add(Rule(
        "join_associativity_left",
        Join(
            Pattern::Op(LogicalOperator::kJoin, {Any("ll"), Any("lr")}, "left"),
            Any("right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (memo.JoinEnumerationClaimed(group) ||
              !HasCanonicalStoredJoinPredicate(memo, expression.children[0],
                                               expression.children[1],
                                               expression)) {
            return;
          }
          const Group& lr = memo.Get(bindings.at("lr"));
          const Group& right = memo.Get(bindings.at("right"));
          if (!memo.JoinGraphDisconnected()) {
            const uint64_t inner_mask = lr.relation_mask | right.relation_mask;
            if (inner_mask != 0 && !memo.InducedSubgraphConnected(inner_mask)) {
              return;
            }
          }
          const GroupId inner =
              memo.EnsureGroup(UnionRelations(lr.relations, right.relations));
          memo.AddExpression(group, memo.NewJoin(bindings.at("ll"), inner));
        },
        LogicalOperator::kJoin));
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (inner_join_comm_and_assoc_sound)
    built.Add(Rule(
        "join_associativity_right",
        Join(Any("left"), Pattern::Op(LogicalOperator::kJoin,
                                      {Any("rl"), Any("rr")}, "right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (memo.JoinEnumerationClaimed(group) ||
              !HasCanonicalStoredJoinPredicate(memo, expression.children[0],
                                               expression.children[1],
                                               expression)) {
            return;
          }
          const Group& left = memo.Get(bindings.at("left"));
          const Group& rl = memo.Get(bindings.at("rl"));
          if (!memo.JoinGraphDisconnected()) {
            const uint64_t inner_mask = left.relation_mask | rl.relation_mask;
            if (inner_mask != 0 && !memo.InducedSubgraphConnected(inner_mask)) {
              return;
            }
          }
          const GroupId inner =
              memo.EnsureGroup(UnionRelations(left.relations, rl.relations));
          memo.AddExpression(group, memo.NewJoin(inner, bindings.at("rr")));
        },
        LogicalOperator::kJoin));
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (core_join_identity_and_empty_sound)
    built.Add(Rule(
        "join_to_cross_if_no_predicate", Join(Any("left"), Any("right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.predicate) {
            return;
          }
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kCrossJoin,
                                       .children = {bindings.at("left"),
                                                    bindings.at("right")}});
        },
        LogicalOperator::kJoin));
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (not_null_and_trivial_selection_sound)
    built.Add(Rule(
        "eliminate_false_selection", Selection(Any()),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate || !*expression.predicate ||
              (*expression.predicate)->Type() != TypeTag::kConstantValue ||
              ContainsParameterSlot(*expression.predicate)) {
            return;
          }
          const Value value =
              (*expression.predicate)->AsConstantValue().GetValue();
          if (!value.IsNull() && value.Truthy()) {
            return;
          }
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                       .children = expression.children});
        },
        LogicalOperator::kSelection));
    // Selection(Selection(X, p1), p2) -> Selection(X, p1 AND p2): adds the
    // merged expression (same child group) with canonical conjunct order.
    // Lean proof: lean/TinylambOpt/ThreeValued.lean (and_inWhere)
    built.Add(Rule(
        "merge_selections", Selection(Selection(Any(), "inner")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const Group& inner_group = memo.Get(bindings.at("inner"));
          for (const LogicalExpression& inner : inner_group.expressions) {
            if (inner.operation != LogicalOperator::kSelection ||
                inner.children.empty() || inner.children[0] == group) {
              continue;
            }
            const Expression merged = CanonicalizeConjuncts(
                BinaryExpressionExp(*inner.predicate, BinaryOperation::kAnd,
                                    *expression.predicate));
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = inner.children,
                                  .predicate = merged});
          }
        },
        LogicalOperator::kSelection));
    // Selection(Scan(t), p): annotate the scan group's filter so
    // implementation rules can choose the index scan plans. Guard rail: never
    // push through outer joins (null-rejection analysis does not exist yet).
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (push_and_split_selection_over_join_sound)
    built.Add(Rule(
        "push_selection_into_scan", SelectionWithin(0, Scan("scan")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const GroupId input = bindings.at("scan");
          if (memo.Get(input).sample_barrier ||
              memo.Get(group).sample_barrier) {
            return;
          }
          // The filtered result owns a scan alternative. Never strengthen the
          // shared input: another UNION/outer-join branch may need all its
          // rows.
          if (memo.Get(input).filter &&
              !memo.MergeScanFilter(group, memo.Get(input).filter)) {
            return;
          }
          if (!memo.MergeScanFilter(group, *expression.predicate)) {
            return;
          }
          for (const auto& scan : memo.Get(input).expressions) {
            if (scan.operation == LogicalOperator::kScan) {
              memo.AddExpression(group, scan);
            }
          }
        },
        LogicalOperator::kSelection));
    // Push safe local predicates to scans on either side of an inner join.
    // The original Selection still checks the full predicate.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (push_and_split_selection_over_join_sound)
    built.Add(Rule(
        "split_selection_over_join", Selection(Join(Any(), Any(), "input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate || !*expression.predicate ||
              !SelectionMayStrengthenSharedScans(memo, group) ||
              HasOuterJoinAlternative(memo, bindings.at("input"))) {
            return;
          }
          PushSingleRelationConjuncts(memo, bindings.at("input"),
                                      *expression.predicate);
        },
        LogicalOperator::kSelection));
    // Selection(SetOp(children), p) is equivalent to the same set operation
    // over Selection(child, p) for every branch when p resolves in every
    // branch.  Set-operation outputs are positionally aligned, so a qualified
    // predicate such as t1.a > 0 must NOT be pushed into a branch that lacks
    // relation t1. Row-wise filtering commutes with duplicate elimination,
    // so this holds for UNION/INTERSECT/EXCEPT including ALL variants.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (push_filter_past_setop_sound)
    built.Add(Rule(
        "push_filter_past_setop", Selection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& setop :
               memo.Get(bindings.at("input")).expressions) {
            const bool is_setop =
                setop.operation == LogicalOperator::kUnion ||
                setop.operation == LogicalOperator::kUnionAll ||
                setop.operation == LogicalOperator::kIntersect ||
                setop.operation == LogicalOperator::kIntersectAll ||
                setop.operation == LogicalOperator::kExcept ||
                setop.operation == LogicalOperator::kExceptAll;
            if (!is_setop || !expression.predicate) {
              continue;
            }
            // Gate: every column in the predicate must resolve in every
            // branch; otherwise pushing would filter on a non-existent or
            // wrong relation.  Qualified columns resolve through the branch
            // relation lists; an unqualified column is pushable only when it
            // resolves *unambiguously* by name in that branch — exactly one
            // of its relations publishes it (a JOIN branch need not have the
            // column in all of its relations).  When the schemas are
            // unavailable the push must refuse.
            const auto touched = (*expression.predicate)->TouchedColumns();
            const auto& schemas = memo.GetTableSchemas();
            const auto schema_for =
                [&](const std::string& relation) -> const Schema* {
              const auto found = schemas.find(relation);
              if (found != schemas.end()) {
                return &found->second;
              }
              for (const auto& [key, schema] : schemas) {
                if (schema.Name() == relation) {
                  return &schema;
                }
              }
              return nullptr;
            };
            // Extract positional output expressions/columns for a branch
            // when available (kProjection target_list or singleton table).
            const auto branch_outputs = [&](const Group& branch)
                -> std::optional<std::vector<NamedExpression>> {
              for (const auto& bexpr : branch.expressions) {
                if (!bexpr.target_list.empty()) {
                  return bexpr.target_list;
                }
                if (bexpr.output_schema.ColumnCount() > 0) {
                  std::vector<NamedExpression> cols;
                  cols.reserve(bexpr.output_schema.ColumnCount());
                  for (size_t i = 0; i < bexpr.output_schema.ColumnCount();
                       ++i) {
                    const ColumnName cn =
                        bexpr.output_schema.GetColumn(i).Name();
                    cols.emplace_back(cn.name, ColumnValueExp(cn));
                  }
                  return cols;
                }
              }
              if (branch.relations.size() == 1) {
                if (const Schema* s = schema_for(branch.relations.front());
                    s != nullptr) {
                  std::vector<NamedExpression> cols;
                  cols.reserve(s->ColumnCount());
                  for (size_t i = 0; i < s->ColumnCount(); ++i) {
                    ColumnName cn = s->GetColumn(i).Name();
                    if (cn.schema.empty()) {
                      cn.schema = branch.relations.front();
                    }
                    cols.emplace_back(cn.name, ColumnValueExp(cn));
                  }
                  return cols;
                }
              }
              return std::nullopt;
            };
            const Group& first_branch = memo.Get(setop.children.front());
            std::optional<std::vector<std::string>> setop_col_names;
            if (setop.output_schema.ColumnCount() > 0) {
              setop_col_names.emplace();
              for (size_t i = 0; i < setop.output_schema.ColumnCount(); ++i) {
                setop_col_names->push_back(
                    setop.output_schema.GetColumn(i).Name().name);
              }
            } else if (!setop.target_list.empty()) {
              setop_col_names.emplace();
              for (const auto& t : setop.target_list) {
                setop_col_names->push_back(t.name);
              }
            } else if (const auto b0 = branch_outputs(first_branch)) {
              setop_col_names.emplace();
              for (const auto& t : *b0) {
                setop_col_names->push_back(t.name);
              }
            }
            const bool positional_branches_ready =
                setop_col_names.has_value() &&
                std::ranges::all_of(setop.children, [&](GroupId cid) {
                  const auto bo = branch_outputs(memo.Get(cid));
                  return bo.has_value() &&
                         bo->size() == setop_col_names->size();
                });

            std::vector<Expression> branch_predicates;
            branch_predicates.reserve(setop.children.size());
            bool pushable = true;
            if (positional_branches_ready) {
              for (const GroupId child : setop.children) {
                const auto bo = branch_outputs(memo.Get(child));
                bool ok = true;
                auto remap_expr = [&](auto& self,  // NOLINT(misc-no-recursion)
                                      const Expression& node) -> Expression {
                  if (!ok || !node) {
                    return node;
                  }
                  if (node->Type() == TypeTag::kColumnValue) {
                    const ColumnName& col =
                        node->AsColumnValue().GetColumnName();
                    std::optional<size_t> pos;
                    for (size_t i = 0; i < setop_col_names->size(); ++i) {
                      if (IdentifierEquals((*setop_col_names)[i], col.name)) {
                        if (pos.has_value()) {
                          ok = false;  // Ambiguous output name.
                          return node;
                        }
                        pos = i;
                      }
                    }
                    if (!pos.has_value() || !(*bo)[*pos].expression) {
                      ok = false;
                      return node;
                    }
                    return (*bo)[*pos].expression;
                  }
                  std::vector<Expression> kids = ExpressionChildren(node);
                  if (kids.empty()) {
                    return node;
                  }
                  for (Expression& k : kids) {
                    k = self(self, k);
                  }
                  return WithExpressionChildren(node, std::move(kids));
                };
                Expression remapped =
                    remap_expr(remap_expr, *expression.predicate);
                if (!ok) {
                  pushable = false;
                  break;
                }
                branch_predicates.push_back(std::move(remapped));
              }
            } else {
              // Fallback for multi-relation branches sharing relation sets
              // (e.g., FULL OUTER JOIN LeftOuter + Anti decomposition).
              auto resolves_in_branch = [&](const Group& branch,
                                            const ColumnName& column) {
                if (!column.schema.empty()) {
                  if (std::ranges::find(branch.relations, column.schema) ==
                      branch.relations.end()) {
                    return false;
                  }
                  const Schema* schema = schema_for(column.schema);
                  return schema != nullptr &&
                         schema->Offset(ColumnName("", column.name)) >= 0;
                }
                if (schemas.empty()) {
                  return false;
                }
                size_t matches = 0;
                for (const auto& rel : branch.relations) {
                  const Schema* schema = schema_for(rel);
                  if (schema != nullptr &&
                      schema->Offset(ColumnName("", column.name)) >= 0) {
                    ++matches;
                  }
                }
                return matches == 1;
              };
              for (const GroupId child : setop.children) {
                const Group& child_group = memo.Get(child);
                for (const ColumnName& column : touched) {
                  if (!resolves_in_branch(child_group, column)) {
                    pushable = false;
                    break;
                  }
                }
                if (!pushable) {
                  break;
                }
                branch_predicates.push_back(*expression.predicate);
              }
            }
            if (!pushable) {
              continue;
            }
            std::vector<GroupId> filtered_children;
            filtered_children.reserve(setop.children.size());
            bool cycle = false;
            for (size_t bi = 0; bi < setop.children.size(); ++bi) {
              const GroupId child = setop.children[bi];
              const Expression& bpred = branch_predicates[bi];
              const GroupId filtered = memo.EnsureDerivedGroup(
                  memo.Get(child).relations,
                  "setop-filter:" + std::to_string(child) + ":" +
                      ExpressionIdentity(bpred));
              if (filtered == child || filtered == group) {
                cycle = true;
                break;
              }
              memo.Get(filtered).branch_local = true;
              memo.AddExpression(
                  filtered,
                  LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {child},
                                    .predicate = bpred});
              filtered_children.push_back(filtered);
            }
            if (cycle) {
              continue;
            }
            LogicalExpression rewritten = setop;
            rewritten.children = std::move(filtered_children);
            memo.AddExpression(group, std::move(rewritten));
          }
        },
        LogicalOperator::kSelection));
    // Selection(Distinct(R)) is equivalent to Distinct(Selection(R)): the
    // predicate depends only on row values, so duplicate elimination and
    // filtering commute without changing the distinct result.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (push_filter_through_distinct_sound)
    built.Add(Rule(
        "push_filter_through_distinct", Selection(Distinct(Any(), "input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& distinct :
               memo.Get(bindings.at("input")).expressions) {
            if (distinct.operation != LogicalOperator::kDistinct ||
                distinct.children.size() != 1 || !expression.predicate) {
              continue;
            }
            const GroupId filtered = memo.EnsureDerivedGroup(
                memo.Get(distinct.children[0]).relations,
                "filter-before-distinct:" +
                    GroupIdsTag({distinct.children[0]}) +
                    (*expression.predicate)->ToString());
            if (filtered == group || filtered == distinct.children[0]) {
              continue;
            }
            InheritBranchLocal(memo, filtered, group);
            memo.AddExpression(
                filtered,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {distinct.children[0]},
                                  .predicate = expression.predicate});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kDistinct,
                                  .children = {filtered}});
          }
        },
        LogicalOperator::kSelection));
    // Projection(UNION ALL) distributes to all branches with positional target
    // remapping. Never push non-injective projections below UNION DISTINCT, as
    // projecting first collapses distinct rows before set deduplication.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (projection_transpose_and_merge_sound)
    built.Add(Rule(
        "push_projection_through_union", Projection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& setop :
               memo.Get(bindings.at("input")).expressions) {
            if (setop.operation != LogicalOperator::kUnionAll ||
                setop.children.empty()) {
              continue;
            }
            const auto& schemas = memo.GetTableSchemas();
            const auto branch_cols = [&](const Group& branch)
                -> std::optional<std::vector<NamedExpression>> {
              for (const auto& bexpr : branch.expressions) {
                if (!bexpr.target_list.empty()) {
                  return bexpr.target_list;
                }
                if (bexpr.output_schema.ColumnCount() > 0) {
                  std::vector<NamedExpression> cols;
                  cols.reserve(bexpr.output_schema.ColumnCount());
                  for (size_t i = 0; i < bexpr.output_schema.ColumnCount();
                       ++i) {
                    const ColumnName cn =
                        bexpr.output_schema.GetColumn(i).Name();
                    cols.emplace_back(cn.name, ColumnValueExp(cn));
                  }
                  return cols;
                }
              }
              if (branch.relations.size() == 1) {
                const auto found = schemas.find(branch.relations.front());
                if (found != schemas.end()) {
                  std::vector<NamedExpression> cols;
                  cols.reserve(found->second.ColumnCount());
                  for (size_t i = 0; i < found->second.ColumnCount(); ++i) {
                    ColumnName cn = found->second.GetColumn(i).Name();
                    if (cn.schema.empty()) {
                      cn.schema = branch.relations.front();
                    }
                    cols.emplace_back(cn.name, ColumnValueExp(cn));
                  }
                  return cols;
                }
              }
              return std::nullopt;
            };
            std::optional<std::vector<std::string>> out_names;
            if (setop.output_schema.ColumnCount() > 0) {
              out_names.emplace();
              for (size_t i = 0; i < setop.output_schema.ColumnCount(); ++i) {
                out_names->push_back(
                    setop.output_schema.GetColumn(i).Name().name);
              }
            } else if (!setop.target_list.empty()) {
              out_names.emplace();
              for (const auto& t : setop.target_list) {
                out_names->push_back(t.name);
              }
            } else if (const auto b0 =
                           branch_cols(memo.Get(setop.children[0]))) {
              out_names.emplace();
              for (const auto& t : *b0) {
                out_names->push_back(t.name);
              }
            }

            std::vector<GroupId> projected_children;
            projected_children.reserve(setop.children.size());
            bool cycle = false;
            for (const GroupId child : setop.children) {
              std::vector<NamedExpression> child_targets =
                  expression.target_list;
              if (out_names.has_value()) {
                const auto bo = branch_cols(memo.Get(child));
                if (!bo.has_value() || bo->size() != out_names->size()) {
                  cycle = true;
                  break;
                }
                bool ok = true;
                auto remap = [&](auto& self,  // NOLINT(misc-no-recursion)
                                 const Expression& node) -> Expression {
                  if (!ok || !node) {
                    return node;
                  }
                  if (node->Type() == TypeTag::kColumnValue) {
                    const ColumnName& col =
                        node->AsColumnValue().GetColumnName();
                    std::optional<size_t> pos;
                    for (size_t i = 0; i < out_names->size(); ++i) {
                      if (IdentifierEquals((*out_names)[i], col.name)) {
                        if (pos.has_value()) {
                          ok = false;
                          return node;
                        }
                        pos = i;
                      }
                    }
                    if (!pos.has_value() || !(*bo)[*pos].expression) {
                      ok = false;
                      return node;
                    }
                    return (*bo)[*pos].expression;
                  }
                  std::vector<Expression> kids = ExpressionChildren(node);
                  if (kids.empty()) {
                    return node;
                  }
                  for (Expression& k : kids) {
                    k = self(self, k);
                  }
                  return WithExpressionChildren(node, std::move(kids));
                };
                for (NamedExpression& target : child_targets) {
                  target.expression = remap(remap, target.expression);
                  if (!ok) {
                    break;
                  }
                }
                if (!ok) {
                  cycle = true;
                  break;
                }
              }
              const GroupId projected = memo.EnsureDerivedGroup(
                  memo.Get(child).relations,
                  "setop-projection:" + std::to_string(child) + ":" +
                      TargetListFingerprint(child_targets));
              if (projected == child || projected == group) {
                cycle = true;
                break;
              }
              memo.AddExpression(
                  projected,
                  LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {child},
                                    .target_list = std::move(child_targets)});
              projected_children.push_back(projected);
            }
            if (cycle) {
              continue;
            }
            LogicalExpression rewritten = setop;
            rewritten.children = std::move(projected_children);
            memo.AddExpression(group, std::move(rewritten));
          }
        },
        LogicalOperator::kProjection));
    // Projection(Join(L, R)): retain only columns needed by the projection
    // and the join predicate on each side.  The top projection remains in
    // place because its expressions still define the output schema.  This is
    // deliberately limited to qualified columns and inner joins; resolving
    // ambiguous names or null-rejection belongs to the analyzer rather than to
    // this conservative memo rewrite; kOuterJoin exists in the memo but this
    // rule only binds kJoin.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (projection_transpose_and_merge_sound)
    built.Add(Rule(
        "push_projection_through_join", Projection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const Group& input_group = memo.Get(bindings.at("input"));
          // Fixpoint guard: a join this rule already built over pruned
          // children must not be pruned again (each pass would wrap another
          // projection layer around the already-projected children).
          if (input_group.tag.starts_with("join-project-join:")) {
            return;
          }
          const std::vector<std::string> input_relations =
              input_group.relations;
          for (const LogicalExpression& join : input_group.expressions) {
            if (join.operation != LogicalOperator::kJoin ||
                join.children.size() != 2) {
              continue;
            }
            if (memo.Get(join.children[0])
                    .tag.starts_with("join-project-left:") ||
                memo.Get(join.children[1])
                    .tag.starts_with("join-project-right:")) {
              continue;
            }
            const Group& left = memo.Get(join.children[0]);
            const Group& right = memo.Get(join.children[1]);
            const std::vector<std::string> left_relations = left.relations;
            const std::vector<std::string> right_relations = right.relations;
            std::vector<std::vector<ColumnName>> required(2);
            bool safe = true;
            const auto collect = [&](const Expression& item) {
              if (!item) {
                return;
              }
              for (const ColumnName& column : item->TouchedColumns()) {
                if (column.schema.empty()) {
                  safe = false;
                  return;
                }
                const bool in_left =
                    std::ranges::find(left.relations, column.schema) !=
                    left.relations.end();
                const bool in_right =
                    std::ranges::find(right.relations, column.schema) !=
                    right.relations.end();
                if (in_left == in_right) {
                  safe = false;
                  return;
                }
                auto& side = required[in_left ? 0 : 1];
                if (std::ranges::find(side, column) == side.end()) {
                  side.push_back(column);
                }
              }
            };
            for (const NamedExpression& output : expression.target_list) {
              collect(output.expression);
              if (!safe) {
                break;
              }
            }
            if (safe && join.predicate) {
              collect(*join.predicate);
            }
            if (!safe || required[0].empty() || required[1].empty()) {
              continue;
            }

            const std::string signature = [&] {
              std::string result;
              for (const auto& columns : required) {
                result.push_back('|');
                result += std::to_string(columns.size()) + ':';
                for (const ColumnName& column : columns) {
                  const std::string name = column.ToString();
                  result += std::to_string(name.size()) + ':' + name;
                }
              }
              return result;
            }();
            const GroupId projected_left = memo.EnsureDerivedGroup(
                left_relations,
                "join-project-left:" + GroupIdsTag({join.children[0]}) +
                    signature);
            const GroupId projected_right = memo.EnsureDerivedGroup(
                right_relations,
                "join-project-right:" + GroupIdsTag({join.children[1]}) +
                    signature);
            std::vector<NamedExpression> left_targets;
            std::vector<NamedExpression> right_targets;
            left_targets.reserve(required[0].size());
            right_targets.reserve(required[1].size());
            for (const ColumnName& column : required[0]) {
              left_targets.emplace_back(column);
            }
            for (const ColumnName& column : required[1]) {
              right_targets.emplace_back(column);
            }
            if (projected_left != join.children[0]) {
              memo.AddExpression(
                  projected_left,
                  LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {join.children[0]},
                                    .target_list = std::move(left_targets)});
            }
            if (projected_right != join.children[1]) {
              memo.AddExpression(
                  projected_right,
                  LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {join.children[1]},
                                    .target_list = std::move(right_targets)});
            }

            LogicalExpression rewritten_join = join;
            rewritten_join.children = {projected_left, projected_right};
            const GroupId projected_join = memo.EnsureDerivedGroup(
                input_relations,
                "join-project-join:" +
                    GroupIdsTag({join.children[0], join.children[1]}) +
                    PredicateTag(join.predicate) + signature);
            if (projected_join == group) {
              continue;
            }
            memo.AddExpression(projected_join, std::move(rewritten_join));
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = {projected_join},
                                  .target_list = expression.target_list});
          }
        },
        LogicalOperator::kProjection));
    // Projection(Projection(X)): compose the outer target list through the
    // inner one so later costing sees a single projection (Calcite
    // ProjectMerge).
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (projection_transpose_and_merge_sound)
    built.Add(Rule(
        "merge_projections", Projection(Projection(Any(), "inner")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& inner :
               memo.Get(bindings.at("inner")).expressions) {
            if (inner.operation != LogicalOperator::kProjection) {
              continue;
            }
            std::vector<NamedExpression> composed;
            composed.reserve(expression.target_list.size());
            bool ok = true;
            for (const NamedExpression& output : expression.target_list) {
              std::optional<Expression> rewritten =
                  RewriteThroughOutputs(output.expression, inner.target_list);
              if (!rewritten) {
                ok = false;
                break;
              }
              composed.emplace_back(output.name, *rewritten);
            }
            if (!ok || composed.empty() || inner.children.empty() ||
                inner.children[0] == group) {
              continue;
            }
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = inner.children,
                                  .target_list = std::move(composed),
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kProjection));
    // Selection(Projection(X), p): rewrite p in terms of X and push it under
    // the projection (FilterProjectTranspose). The group keeps producing the
    // projected schema.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (projection_transpose_and_merge_sound)
    built.Add(Rule(
        "push_selection_through_projection",
        Selection(Projection(Any(), "proj")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& projection :
               memo.Get(bindings.at("proj")).expressions) {
            if (projection.operation != LogicalOperator::kProjection) {
              continue;
            }
            std::optional<Expression> rewritten = RewriteThroughOutputs(
                *expression.predicate, projection.target_list);
            if (!rewritten || !*rewritten) {
              continue;
            }
            const auto& rewritten_predicate = *rewritten;
            const GroupId input = projection.children[0];
            const GroupId filtered = memo.EnsureDerivedGroup(
                memo.Get(input).relations,
                "sel-below-proj:" + GroupIdsTag({input}) +
                    rewritten_predicate->ToString());
            if (filtered == group || filtered == input) {
              continue;
            }
            InheritBranchLocal(memo, filtered, group);
            memo.AddExpression(
                filtered,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {input},
                                  .predicate = rewritten_predicate});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = {filtered},
                                  .target_list = projection.target_list});
          }
        },
        LogicalOperator::kSelection));
    // Limit(Projection(X)): project after the cut so the scan/join below
    // produces fewer rows (ProjectLimitTranspose / LimitProjectTranspose).
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (push_limit_and_topn_through_projection_sound)
    built.Add(Rule(
        "push_limit_through_projection", Limit(Projection(Any(), "proj")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          // WITH TIES needs the pre-projection order and the boundary row to
          // identify peers; moving the cut below the Projection loses both.
          if (expression.with_ties) {
            return;
          }
          for (const LogicalExpression& projection :
               memo.Get(bindings.at("proj")).expressions) {
            if (projection.operation != LogicalOperator::kProjection) {
              continue;
            }
            const GroupId input = projection.children[0];
            const GroupId limited = memo.EnsureDerivedGroup(
                memo.Get(input).relations,
                "lim-below-proj:" + GroupIdsTag({input}) +
                    std::to_string(expression.limit_count) + ":" +
                    std::to_string(expression.limit_offset) + ":no-ties");
            if (limited == group || limited == input) {
              continue;
            }
            memo.AddExpression(
                limited,
                LogicalExpression{.operation = LogicalOperator::kLimit,
                                  .children = {input},
                                  .limit_count = expression.limit_count,
                                  .limit_offset = expression.limit_offset});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = {limited},
                                  .target_list = projection.target_list,
                                  .output_schema = projection.output_schema});
          }
        },
        LogicalOperator::kLimit));
    // TopN(Projection(R)) can sort R directly when every ordering expression
    // can be translated through the projection.  Keep the projection above
    // TopN so aliases and computed output columns remain unchanged.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (push_limit_and_topn_through_projection_sound)
    built.Add(Rule(
        "topn_push_through_projection", TopN(Projection(Any(), "proj")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const Group& projection_group = memo.Get(bindings.at("proj"));
          for (const LogicalExpression& projection :
               projection_group.expressions) {
            if (projection.operation != LogicalOperator::kProjection ||
                projection.children.size() != 1) {
              continue;
            }
            std::vector<NamedExpression> translated_keys;
            translated_keys.reserve(expression.target_list.size());
            bool translatable = true;
            for (const NamedExpression& key : expression.target_list) {
              const std::optional<Expression> translated =
                  RewriteThroughOutputs(key.expression, projection.target_list);
              if (!translated || !*translated) {
                translatable = false;
                break;
              }
              translated_keys.emplace_back("", *translated);
            }
            if (!translatable || translated_keys.empty()) {
              continue;
            }

            const std::vector<std::string> input_relations =
                memo.Get(projection.children[0]).relations;
            std::string signature =
                "topn-below-proj:" + GroupIdsTag({projection.children[0]}) +
                std::to_string(expression.limit_count) + ":" +
                std::to_string(expression.limit_offset) +
                (expression.prior_limit_offset != 0
                     ? ":p" + std::to_string(expression.prior_limit_offset)
                     : "");
            for (const NamedExpression& key : translated_keys) {
              const std::string text = key.expression->ToString();
              signature.push_back('|');
              AppendInteger(signature, text.size());
              signature.push_back(':');
              signature.append(text);
            }
            signature += "|direction:";
            for (bool ascending : expression.sort_ascending) {
              signature.push_back(ascending ? '1' : '0');
            }
            signature += "|nulls:";
            for (const auto nulls_first : expression.sort_nulls_first) {
              signature.push_back(nulls_first ? (*nulls_first ? '1' : '0')
                                              : '?');
            }
            signature += expression.with_ties ? "|ties:1" : "|ties:0";
            // The child group alone does not identify the projection: two
            // different projections over that child can translate the sort
            // keys identically yet publish different output columns. Fold
            // both the target list and the output schema into the tag so
            // their pushed TopNs never share one derived group.
            signature += "|projection:";
            for (const NamedExpression& target : projection.target_list) {
              const std::string text =
                  target.expression ? ExpressionIdentity(target.expression)
                                    : std::string("<null>");
              AppendInteger(signature, target.name.size());
              signature.push_back('/');
              signature.append(target.name);
              signature.push_back('=');
              AppendInteger(signature, text.size());
              signature.push_back(':');
              signature.append(text);
              signature.push_back(';');
            }
            signature += "|schema:";
            for (size_t i = 0; i < projection.output_schema.ColumnCount();
                 ++i) {
              const auto& column = projection.output_schema.GetColumn(i);
              const std::string text =
                  column.Name().ToString() + ":" +
                  std::to_string(static_cast<int>(column.Type()));
              AppendInteger(signature, text.size());
              signature.push_back(':');
              signature.append(text);
            }
            const GroupId pushed =
                memo.EnsureDerivedGroup(input_relations, signature);
            if (pushed == group || pushed == projection.children[0]) {
              continue;
            }
            // RewriteThroughOutputs rebuilds the key expressions through
            // WithExpressionChildren, so a COLLATE wrapper on an ORDER BY key
            // survives the translation. Collation is not a separate logical
            // field: the physical TopN rule reads it back with
            // CollationOfExpression on each translated key, and the signature
            // above length-prefixes the key text (which includes COLLATE).
            memo.AddExpression(
                pushed, LogicalExpression{
                            .operation = LogicalOperator::kTopN,
                            .children = {projection.children[0]},
                            .target_list = std::move(translated_keys),
                            .sort_ascending = expression.sort_ascending,
                            .sort_nulls_first = expression.sort_nulls_first,
                            .limit_count = expression.limit_count,
                            .limit_offset = expression.limit_offset,
                            .prior_limit_offset = expression.prior_limit_offset,
                            .with_ties = expression.with_ties});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = {pushed},
                                  .target_list = projection.target_list,
                                  .output_schema = projection.output_schema});
          }
        },
        LogicalOperator::kTopN));
    // Limit(UNION ALL(children), offset, count) only needs the first
    // offset+count rows from each child.  Keep the parent Limit so the global
    // offset remains correct, while capping every branch independently.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (union_all_push_limit_sound)
    built.Add(Rule(
        "union_all_push_limit", Limit(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          // Capping each UNION ALL branch at offset+count is only sound for a
          // plain LIMIT. WITH TIES needs rows beyond that cap to keep peers of
          // the boundary row, so the pushdown must be skipped entirely.
          if (expression.with_ties || expression.limit_count == 0 ||
              expression.limit_offset >
                  std::numeric_limits<size_t>::max() - expression.limit_count) {
            return;
          }
          if (memo.Get(bindings.at("input"))
                  .tag.starts_with("union-limit-setop:")) {
            return;
          }
          const size_t cap = expression.limit_offset + expression.limit_count;
          for (const LogicalExpression& setop :
               memo.Get(bindings.at("input")).expressions) {
            if (setop.operation != LogicalOperator::kUnionAll ||
                setop.children.size() < 2) {
              continue;
            }
            std::vector<GroupId> limited_children;
            limited_children.reserve(setop.children.size());
            bool cycle = false;
            for (const GroupId child : setop.children) {
              const GroupId limited = memo.EnsureDerivedGroup(
                  memo.Get(child).relations,
                  "union-limit:" + std::to_string(child) + ":" +
                      std::to_string(cap));
              if (limited == child || limited == group) {
                cycle = true;
                break;
              }
              memo.AddExpression(
                  limited,
                  LogicalExpression{.operation = LogicalOperator::kLimit,
                                    .children = {child},
                                    .limit_count = cap,
                                    .limit_offset = 0});
              limited_children.push_back(limited);
            }
            if (cycle) {
              continue;
            }
            const GroupId capped_setop = memo.EnsureDerivedGroup(
                memo.Get(bindings.at("input")).relations,
                "union-limit-setop:" + std::to_string(bindings.at("input")) +
                    ":" + std::to_string(cap));
            if (capped_setop == group) {
              continue;
            }
            LogicalExpression rewritten = setop;
            rewritten.children = std::move(limited_children);
            memo.AddExpression(capped_setop, std::move(rewritten));
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kLimit,
                                  .children = {capped_setop},
                                  .limit_count = expression.limit_count,
                                  .limit_offset = expression.limit_offset});
          }
        },
        LogicalOperator::kLimit));
    // Selection(Aggregation(X), p) for conjuncts that only mention grouping
    // keys: push them below the aggregate (FilterAggregateTranspose). Residual
    // HAVING conjuncts stay above.
    // Lean proof: lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
    //   (repaired_push_sel_through_agg_sound,
    //    cpp_push_sel_through_agg_drops_grouping_bug)
    built.Add(Rule(
        "push_selection_through_aggregation",
        Selection(Aggregation(Any(), "agg")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& aggregation :
               memo.Get(bindings.at("agg")).expressions) {
            if (aggregation.operation != LogicalOperator::kAggregation ||
                aggregation.children.empty() ||
                aggregation.grouping_sets.empty()) {
              // Never push Selection below an ungrouped scalar Aggregation:
              // scalar Aggregation always emits 1 row even on empty input, so
              // pushing a false/filtering predicate below it turns 0 surviving
              // rows into 1 phantom aggregate row.
              continue;
            }
            const GroupId input = aggregation.children[0];
            if (memo.Get(input).tag.starts_with("sel-below-agg:")) {
              continue;
            }
            // Only targets whose columns all belong to `grouping_sets` are safe
            // to filter before grouping; arbitrary aggregate-free targets on
            // functional expressions or ungrouped columns are not.
            std::vector<ColumnName> group_key_cols;
            for (const Expression& key : aggregation.grouping_sets) {
              if (key && key->Type() == TypeTag::kColumnValue) {
                group_key_cols.push_back(key->AsColumnValue().GetColumnName());
              }
            }
            std::vector<NamedExpression> grouping;
            for (const NamedExpression& out :
                 GroupingOutputs(aggregation.target_list)) {
              if (!out.expression) {
                continue;
              }
              const auto touched = out.expression->TouchedColumns();
              const bool covered_by_grouping_sets =
                  !touched.empty() &&
                  std::ranges::all_of(touched, [&](const ColumnName& tc) {
                    return std::ranges::any_of(
                        group_key_cols, [&](const ColumnName& gc) {
                          return SameColumnReference(tc, gc);
                        });
                  });
              if (covered_by_grouping_sets) {
                grouping.push_back(out);
              }
            }
            ReserveGeometric(grouping, group_key_cols.size());
            for (const Expression& key : aggregation.grouping_sets) {
              if (key && key->Type() == TypeTag::kColumnValue) {
                const ColumnName& col = key->AsColumnValue().GetColumnName();
                const bool already_present = std::ranges::any_of(
                    grouping, [&](const NamedExpression& out) {
                      return OutputMatchesColumn(out, col);
                    });
                if (!already_present) {
                  grouping.emplace_back(col.name, key);
                }
              }
            }
            const auto conjuncts = SplitConjuncts(*expression.predicate);
            std::vector<Expression> pushed;
            std::vector<Expression> residual;
            pushed.reserve(conjuncts.size());
            residual.reserve(conjuncts.size());
            for (const Expression& conjunct : conjuncts) {
              if (!conjunct || !SafeToReduceEvaluationCount(conjunct)) {
                residual.push_back(conjunct);
                continue;
              }
              std::optional<Expression> rewritten =
                  RewriteThroughOutputs(conjunct, grouping);
              if (rewritten && !ContainsAggregate(*rewritten) &&
                  SafePlannerExpression(memo, *rewritten) &&
                  CollationOfExpression(*rewritten) == Collation::kNone) {
                pushed.push_back(*rewritten);
              } else {
                residual.push_back(conjunct);
              }
            }
            if (pushed.empty()) {
              continue;
            }
            const GroupId filtered = memo.EnsureDerivedGroup(
                memo.Get(input).relations,
                "sel-below-agg:" + GroupIdsTag({input}) +
                    CombineConjuncts(pushed)->ToString());
            if (filtered == group || filtered == input) {
              continue;
            }
            InheritBranchLocal(memo, filtered, group);
            memo.AddExpression(
                filtered,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {input},
                                  .predicate = CombineConjuncts(pushed)});
            if (residual.empty()) {
              memo.AddExpression(
                  group, LogicalExpression{
                             .operation = LogicalOperator::kAggregation,
                             .children = {filtered},
                             .predicate = aggregation.predicate,
                             .target_list = aggregation.target_list,
                             .output_schema = aggregation.output_schema,
                             .partition_by = aggregation.partition_by,
                             .grouping_sets = aggregation.grouping_sets});
              continue;
            }
            const GroupId new_agg = memo.EnsureDerivedGroup(
                memo.Get(group).relations,
                "agg-after-sel-push:" + GroupIdsTag({filtered}) +
                    TargetListFingerprint(aggregation.target_list) + "#" +
                    CombineConjuncts(residual)->ToString());
            if (new_agg == group || new_agg == filtered) {
              continue;
            }
            InheritBranchLocal(memo, new_agg, group);
            memo.AddExpression(
                new_agg,
                LogicalExpression{.operation = LogicalOperator::kAggregation,
                                  .children = {filtered},
                                  .predicate = aggregation.predicate,
                                  .target_list = aggregation.target_list,
                                  .output_schema = aggregation.output_schema,
                                  .partition_by = aggregation.partition_by,
                                  .grouping_sets = aggregation.grouping_sets});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {new_agg},
                                  .predicate = CombineConjuncts(residual)});
          }
        },
        LogicalOperator::kSelection));
    // Inner-join equality a.x = b.y plus a.x = k implies b.y = k (predicate
    // inference / transitive closure). Outer joins are not in this memo.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (same_domain_infer_join_constants_and_inequalities_sound,
    //    cpp_cross_type_int64_double_nontransitive_bug)
    built.Add(Rule(
        "infer_join_predicates", Join(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (SelectionMayStrengthenSharedScans(memo, group) &&
              expression.predicate) {
            InferJoinPredicates(memo, *expression.predicate);
          }
        },
        LogicalOperator::kJoin));
    // Limit(Limit(X)): compose offset and take the tighter remaining count
    // (LimitMerge).
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    // (merge_limits_sound)
    built.Add(Rule(
        "merge_limits", Limit(Limit(Any(), "inner")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          for (const LogicalExpression& inner :
               memo.Get(bindings.at("inner")).expressions) {
            if (inner.operation != LogicalOperator::kLimit ||
                inner.children.empty() || inner.children[0] == group ||
                inner.prior_limit_offset != 0 ||
                expression.prior_limit_offset != 0) {
              continue;
            }
            // Composing offsets/counts assumes plain limits. WITH TIES on
            // either side changes which rows survive (peers of the boundary
            // row), so the merged limit must not silently drop that flag.
            if (inner.with_ties || expression.with_ties) {
              continue;
            }
            if (inner.limit_offset >
                std::numeric_limits<size_t>::max() - expression.limit_offset) {
              continue;
            }
            const size_t offset = inner.limit_offset + expression.limit_offset;
            const bool empty = inner.limit_count != 0 &&
                               expression.limit_offset >= inner.limit_count;
            size_t count = 0;
            if (!empty) {
              if (inner.limit_count == 0) {
                count = expression.limit_count;
              } else if (expression.limit_count == 0) {
                count = inner.limit_count - expression.limit_offset;
              } else {
                count = std::min(expression.limit_count,
                                 inner.limit_count - expression.limit_offset);
              }
            }
            if (empty) {
              memo.AddExpression(
                  group, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                           .children = inner.children});
            } else {
              memo.AddExpression(
                  group, LogicalExpression{.operation = LogicalOperator::kLimit,
                                           .children = inner.children,
                                           .limit_count = count,
                                           .limit_offset = offset});
            }
          }
        },
        LogicalOperator::kLimit));
    // Sort(Sort(R)) needs only one sort when the two key lists are compatible
    // prefixes.  Preserve the stronger order when the inner order already
    // satisfies the outer prefix; otherwise sort R directly by the outer
    // keys, which include the inner prefix.  NULL ordering is part of the
    // key identity, so incompatible explicit/default NULL placement is not
    // merged.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (sort_merge_and_double_sort_sound)
    built.Add(Rule(
        "sort_merge_of_compatible_orders", Sort(Sort(Any(), "inner")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& outer) {
          const Group& inner_group = memo.Get(bindings.at("inner"));
          for (const LogicalExpression& inner : inner_group.expressions) {
            if (inner.operation != LogicalOperator::kSort ||
                inner.children.size() != 1 || inner.children[0] == group ||
                inner.target_list.size() != inner.sort_ascending.size() ||
                outer.target_list.size() != outer.sort_ascending.size()) {
              continue;
            }
            const auto same_key = [](const LogicalExpression& a, size_t ai,
                                     const LogicalExpression& b, size_t bi) {
              const std::optional<bool> a_null = ai < a.sort_nulls_first.size()
                                                     ? a.sort_nulls_first[ai]
                                                     : std::nullopt;
              const std::optional<bool> b_null = bi < b.sort_nulls_first.size()
                                                     ? b.sort_nulls_first[bi]
                                                     : std::nullopt;
              if (!a.target_list[ai].expression ||
                  !b.target_list[bi].expression) {
                return false;
              }
              return a.target_list[ai].expression->ToString() ==
                         b.target_list[bi].expression->ToString() &&
                     a.sort_ascending[ai] == b.sort_ascending[bi] &&
                     a_null == b_null;
            };
            const auto is_prefix = [&](const LogicalExpression& prefix,
                                       const LogicalExpression& full) {
              if (prefix.target_list.size() > full.target_list.size()) {
                return false;
              }
              for (size_t i = 0; i < prefix.target_list.size(); ++i) {
                if (!same_key(prefix, i, full, i)) {
                  return false;
                }
              }
              return true;
            };
            if (is_prefix(outer, inner)) {
              LogicalExpression merged = inner;
              merged.children = inner.children;
              memo.AddExpression(group, std::move(merged));
            } else if (is_prefix(inner, outer)) {
              LogicalExpression merged = outer;
              merged.children = inner.children;
              memo.AddExpression(group, std::move(merged));
            }
          }
        },
        LogicalOperator::kSort));
    // Selection(true, X) ≡ X (FilterTrue). Copy child alternatives into this
    // group so costing can skip a residual filter.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (not_null_and_trivial_selection_sound)
    built.Add(Rule(
        "eliminate_true_selection", Selection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate || !*expression.predicate ||
              (*expression.predicate)->Type() != TypeTag::kConstantValue ||
              ContainsParameterSlot(*expression.predicate)) {
            return;
          }
          const Value value =
              (*expression.predicate)->AsConstantValue().GetValue();
          if (value.IsNull() || !value.Truthy()) {
            return;
          }
          const GroupId input = bindings.at("input");
          const Group& input_group = memo.Get(input);
          // The copied alternatives implement against this group's filter
          // (implementation_rules reads memo.Get(group).filter), so a scan
          // filter that lived only on the input group must move with them —
          // the same contract push_selection_into_scan and
          // pk_unique_distinct_elimination follow. A non-null filter implies
          // a single-relation input, and this unary Selection preserves the
          // relation set, so the destination is single-relation as well.
          bool filter_merged = !input_group.filter;
          if (input != group && input_group.filter &&
              memo.Get(group).relations.size() == 1) {
            // The predicate may be branch-local (a set-op branch / OR arm).
            // Mark the destination before moving it, otherwise a later rule
            // would treat this group's filter as global and merge it into a
            // scan shared with the other branches.
            InheritBranchLocal(memo, group, input);
            filter_merged = memo.MergeScanFilter(group, input_group.filter);
          }
          for (const LogicalExpression& child : input_group.expressions) {
            if (child.operation == LogicalOperator::kScan && !filter_merged) {
              continue;
            }
            bool refs_group = false;
            for (GroupId c : child.children) {
              if (c == group) {
                refs_group = true;
                break;
              }
            }
            if (refs_group) {
              continue;
            }
            memo.AddExpression(group, child);
          }
        },
        LogicalOperator::kSelection));
    // INTERSECT with an empty branch is empty regardless of the other
    // branches. EXCEPT with an empty left branch is empty as well. Materialize
    // the result as an Empty expression in the target group; the target
    // relation set can differ from the individual set-operation branches, so
    // the empty node receives a base group with the complete relation set.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (setop_empty_simplification_sound)
    built.Add(Rule(
        "setop_empty_simplification", Pattern::Any(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const bool intersect =
              expression.operation == LogicalOperator::kIntersect ||
              expression.operation == LogicalOperator::kIntersectAll;
          const bool except =
              expression.operation == LogicalOperator::kExcept ||
              expression.operation == LogicalOperator::kExceptAll;
          if ((!intersect && !except) || expression.children.size() < 2) {
            return;
          }
          // INTERSECT empties when ANY branch is empty; EXCEPT only when
          // its LEFT branch is empty (A EXCEPT empty(B) is just A -- adding
          // an Empty alternative there would collapse a non-empty result).
          // This is intentionally different from setop_empty_identity below:
          // that rule fires on an empty RIGHT branch and copies the surviving
          // left input, while this one fires on an empty LEFT branch and
          // produces Empty. They therefore describe different source states
          // even though both operate on the same relation set; keeping both
          // alternatives is deliberate and not a duplicate rule.
          const bool empties =
              intersect
                  ? std::ranges::any_of(
                        expression.children,
                        [&](GroupId child) {
                          return std::ranges::any_of(
                              memo.Get(child).expressions,
                              [](const LogicalExpression& candidate) {
                                return candidate.operation ==
                                       LogicalOperator::kEmpty;
                              });
                        })
                  : except &&
                        std::ranges::any_of(
                            memo.Get(expression.children.front()).expressions,
                            [](const LogicalExpression& candidate) {
                              return candidate.operation ==
                                     LogicalOperator::kEmpty;
                            });
          if (!empties) {
            return;
          }
          const GroupId base = memo.EnsureGroup(memo.Get(group).relations);
          if (base == group) {
            return;
          }
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                       .children = {base}});
        },
        {LogicalOperator::kIntersect, LogicalOperator::kIntersectAll,
         LogicalOperator::kExcept, LogicalOperator::kExceptAll}));
    // Empty branches are identity elements for UNION ALL and for the right
    // side of EXCEPT ALL.  DISTINCT variants retain their duplicate-elision
    // contract by inserting a logical Distinct around the surviving branch.
    // Keeping these alternatives in the memo lets costing choose the cheap
    // branch without making the rewrite depend on a particular physical
    // implementation.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (setop_identity_and_union_rules_sound)
    built.Add(Rule(
        "setop_empty_identity", Pattern::Any(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const auto is_empty = [&](GroupId child) {
            return std::ranges::any_of(memo.Get(child).expressions,
                                       [](const LogicalExpression& candidate) {
                                         return candidate.operation ==
                                                LogicalOperator::kEmpty;
                                       });
          };
          const auto copy_child = [&](GroupId child) {
            for (const LogicalExpression& alternative :
                 memo.Get(child).expressions) {
              bool refs_group = false;
              for (GroupId c : alternative.children) {
                if (c == group) {
                  refs_group = true;
                  break;
                }
              }
              if (refs_group) {
                continue;
              }
              memo.AddExpression(group, alternative);
            }
          };
          if (expression.children.size() < 2) {
            return;
          }
          const bool has_empty =
              std::ranges::any_of(expression.children, is_empty);
          if (!has_empty) {
            return;
          }

          if (expression.operation == LogicalOperator::kUnionAll) {
            std::vector<GroupId> survivors;
            survivors.reserve(expression.children.size());
            for (GroupId child : expression.children) {
              if (!is_empty(child)) {
                survivors.push_back(child);
              }
            }
            if (survivors.empty()) {
              // Every branch is empty: the union itself is empty (this is
              // how an all-empty GROUPING SETS / multi-branch plan folds).
              const GroupId base = memo.EnsureGroup(memo.Get(group).relations);
              if (base != group) {
                memo.AddExpression(
                    group,
                    LogicalExpression{.operation = LogicalOperator::kEmpty,
                                      .children = {base}});
              }
              return;
            }
            std::vector<std::string> survivor_relations;
            for (GroupId child : survivors) {
              survivor_relations =
                  UnionRelations(survivor_relations, memo.Get(child).relations);
            }
            if (survivor_relations != memo.Get(group).relations) {
              return;
            }
            if (survivors.size() == 1) {
              copy_child(survivors.front());
            } else if (survivors.size() >= 2) {
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                    .children = std::move(survivors)});
            }
            return;
          }

          if (expression.operation != LogicalOperator::kUnion &&
              expression.operation != LogicalOperator::kExceptAll &&
              expression.operation != LogicalOperator::kExcept) {
            return;
          }

          if (expression.operation == LogicalOperator::kExceptAll) {
            if (!is_empty(expression.children.back())) {
              return;
            }
            if (memo.Get(expression.children.front()).relations !=
                memo.Get(group).relations) {
              return;
            }
            copy_child(expression.children.front());
            return;
          }

          if (expression.operation == LogicalOperator::kExcept) {
            if (!is_empty(expression.children.back())) {
              return;
            }
            if (memo.Get(expression.children.front()).relations !=
                memo.Get(group).relations) {
              return;
            }
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kDistinct,
                                  .children = {expression.children.front()}});
            return;
          }

          // UNION DISTINCT: an empty branch can be removed, but the result
          // still needs duplicate elimination.
          std::vector<GroupId> survivors;
          survivors.reserve(expression.children.size());
          for (GroupId child : expression.children) {
            if (!is_empty(child)) {
              survivors.push_back(child);
            }
          }
          if (survivors.empty()) {
            // Distinct union of empty branches is empty.
            const GroupId base = memo.EnsureGroup(memo.Get(group).relations);
            if (base != group) {
              memo.AddExpression(
                  group, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                           .children = {base}});
            }
            return;
          }
          std::vector<std::string> survivor_relations;
          for (GroupId child : survivors) {
            survivor_relations =
                UnionRelations(survivor_relations, memo.Get(child).relations);
          }
          if (survivor_relations != memo.Get(group).relations) {
            return;
          }
          if (survivors.size() == 1) {
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kDistinct,
                                  .children = {survivors.front()}});
            return;
          }
          const GroupId union_all = memo.EnsureDerivedGroup(
              memo.Get(group).relations,
              "setop-empty-union-all:" + GroupIdsTag(survivors));
          memo.AddExpression(
              union_all,
              LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                .children = survivors});
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {union_all}});
        },
        {LogicalOperator::kUnion, LogicalOperator::kUnionAll,
         LogicalOperator::kExcept, LogicalOperator::kExceptAll}));
    // UNION DISTINCT is equivalent to UNION ALL followed by duplicate
    // elimination. Keeping both forms in the memo lets the implementation
    // rules choose the direct set operator or the reusable append + distinct
    // pipeline independently.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (setop_identity_and_union_rules_sound)
    built.Add(Rule(
        "union_to_union_all_plus_distinct",
        Pattern::Op(LogicalOperator::kUnion, {}),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const GroupId union_all = memo.EnsureDerivedGroup(
              memo.Get(group).relations,
              "union-all-for-distinct:" + GroupIdsTag(expression.children));
          memo.AddExpression(
              union_all,
              LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                .children = expression.children});
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {union_all}});
        },
        LogicalOperator::kUnion));
    // Flatten nested UNION ALL branches into one n-ary append node.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (setop_identity_and_union_rules_sound)
    built.Add(Rule(
        "union_all_merge", Pattern::Op(LogicalOperator::kUnionAll, {}),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          std::vector<GroupId> flattened;
          flattened.reserve(expression.children.size());
          bool changed = false;
          for (const GroupId child : expression.children) {
            const auto nested = std::ranges::find_if(
                memo.Get(child).expressions, [](const LogicalExpression& item) {
                  return item.operation == LogicalOperator::kUnionAll;
                });
            if (nested == memo.Get(child).expressions.end()) {
              flattened.push_back(child);
              continue;
            }
            flattened.insert(flattened.end(), nested->children.begin(),
                             nested->children.end());
            changed = true;
          }
          if (changed && flattened.size() >= 2) {
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                  .children = std::move(flattened)});
          }
        },
        LogicalOperator::kUnionAll));

    // push_filter_through_left_join_left_side: Selection(pred, OuterJoin(L, R))
    //   -> Selection(pred, OuterJoin(Selection(pred, L), R))
    // when pred references only columns from L and L is the preserved side
    // (join_type 0 = LEFT). Safe because the Selection on L filters rows
    // before the outer join, and unmatched L rows still get NULL-padded on
    // the right. For RIGHT/FULL outer joins L is the NULL-supplying side:
    // filtering it before the join would drop padded output rows, so the
    // rule must not fire there.
    // Lean proof: lean/TinylambOpt/JoinPreaggregation.lean
    //   (leftOuterJoin_filter_left)
    built.Add(Rule(
        "push_filter_through_left_join_left_side",
        Selection(OuterJoin(Any("left"), Any("right"), "join")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate) {
            return;
          }
          // Fixpoint guard: a join group this rule already built carries the
          // push; re-pushing above it would derive an endless chain of
          // filtered groups (each new Selection matches the pattern again).
          if (memo.Get(bindings.at("join"))
                  .tag.starts_with("left-join-filtered-join:")) {
            return;
          }
          const Expression pred = *expression.predicate;
          // Get the left child group's relations.
          const Group& left_group = memo.Get(bindings.at("left"));
          std::unordered_set<std::string> left_relations;
          left_relations.reserve(left_group.relations.size());
          for (const auto& rel : left_group.relations) {
            left_relations.insert(rel);
          }
          if (left_relations.empty()) {
            return;
          }
          // Only push if predicate references only left-side relations.
          if (!ReferencesOnly(pred, left_relations)) {
            return;
          }
          // Only the preserved (left) side may be filtered early. RIGHT and
          // FULL outer joins NULL-supply the left side, so dropping left rows
          // here would remove NULL-padded output rows from the result.  A
          // group may hold several outer-join alternatives (RIGHT is
          // normalized to a swapped LEFT, FULL is decomposed), and the left
          // scan group's filter is shared by all of them: refuse unless every
          // outer-join alternative has the same preserved left/NULL-supplying
          // right orientation, otherwise the pushed filter leaks into a
          // null-supplying side.
          std::unordered_set<std::string> right_relations;
          for (const auto& rel : memo.Get(bindings.at("right")).relations) {
            right_relations.insert(rel);
          }
          const auto same_relations =
              [](const std::vector<std::string>& actual,
                 const std::unordered_set<std::string>& expected) {
                if (actual.size() != expected.size()) {
                  return false;
                }
                return std::ranges::all_of(actual, [&](const std::string& rel) {
                  return expected.contains(rel);
                });
              };
          for (const LogicalExpression& join :
               memo.Get(bindings.at("join")).expressions) {
            if (join.operation != LogicalOperator::kOuterJoin ||
                join.children.size() != 2) {
              continue;
            }
            if (join.join_type != 0 ||
                !same_relations(memo.Get(join.children[0]).relations,
                                left_relations) ||
                !same_relations(memo.Get(join.children[1]).relations,
                                right_relations)) {
              return;
            }
          }
          const std::vector<LogicalExpression> guarded_joins = [&] {
            std::vector<LogicalExpression> kept;
            kept.reserve(memo.Get(bindings.at("join")).expressions.size());
            for (const LogicalExpression& join :
                 memo.Get(bindings.at("join")).expressions) {
              if (join.operation == LogicalOperator::kOuterJoin &&
                  join.join_type == 0) {
                kept.push_back(join);
              }
            }
            return kept;
          }();
          if (guarded_joins.empty()) {
            return;
          }
          // Snapshot the guarded join alternatives before mutating the join
          // group (guarded_joins above).
          // Selection(pred) filters the left input from a dedicated derived
          // group; adding it into the left group itself would be a
          // self-referencing expression.
          const GroupId filtered_left = memo.EnsureDerivedGroup(
              memo.Get(bindings.at("left")).relations,
              "left-join-filter:" + GroupIdsTag({bindings.at("left")}) +
                  pred->ToString());
          if (filtered_left == bindings.at("left") || filtered_left == group) {
            return;
          }
          InheritBranchLocal(memo, filtered_left, group);
          memo.AddExpression(
              filtered_left,
              LogicalExpression{.operation = LogicalOperator::kSelection,
                                .children = {bindings.at("left")},
                                .predicate = pred});
          // The filtered outer join gets its OWN derived group.  Adding it to
          // the shared join group itself strengthened every consumer of that
          // group with this Selection's predicate: an or_to_union split puts
          // one Selection per branch over the same join group, so each
          // branch's partition predicate leaked into all the others and the
          // union lost every row but one branch's.
          const GroupId filtered_join = memo.EnsureDerivedGroup(
              memo.Get(bindings.at("join")).relations,
              "left-join-filtered-join:" +
                  GroupIdsTag({bindings.at("join"), filtered_left}) +
                  pred->ToString());
          if (filtered_join == bindings.at("join") || filtered_join == group) {
            return;
          }
          InheritBranchLocal(memo, filtered_join, group);
          for (const LogicalExpression& join : guarded_joins) {
            // Rebuild the outer join with the filtered left input.  The join
            // condition stays the original one: the Selection predicate is a
            // row filter on the left side, not an ON-clause conjunct.
            memo.AddExpression(
                filtered_join,
                LogicalExpression{
                    .operation = LogicalOperator::kOuterJoin,
                    .children = {filtered_left, bindings.at("right")},
                    .predicate = join.predicate,
                    .target_list = join.target_list,
                    .join_type = join.join_type,
                    .output_schema = join.output_schema});
          }
          // Wrap with the original Selection (idempotent, keeps the plan
          // shape stable while the filtered join carries the push).
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kSelection,
                                       .children = {filtered_join},
                                       .predicate = pred});
        },
        LogicalOperator::kSelection));

    // join_on_false_to_empty: Join(L, R, FALSE/NULL predicate) -> Empty.
    // When the join predicate is a constant FALSE or NULL, no rows can match.
    // The empty alternative preserves the group's relation set (a Limit over
    // the left child alone would fail relation validation and drop the right
    // side's schema).
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (core_join_identity_and_empty_sound)
    built.Add(Rule(
        "join_on_false_to_empty", Join(Any("left"), Any("right")),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate) {
            return;
          }
          const Expression pred = *expression.predicate;
          if (!pred || pred->Type() != TypeTag::kConstantValue ||
              ContainsParameterSlot(pred)) {
            return;
          }
          const Value val = pred->AsConstantValue().GetValue();
          if (!val.IsNull() && val.Truthy()) {
            return;
          }
          // Predicate is FALSE or NULL: the join yields no rows.
          const GroupId base = memo.EnsureGroup(memo.Get(group).relations);
          if (base == group) {
            return;
          }
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                       .children = {base}});
        },
        LogicalOperator::kJoin));

    // distinct_over_group_by: Distinct(Aggregate(...GROUP BY keys...)) ->
    //   Aggregate(...GROUP BY keys...) since GROUP BY already eliminates
    //   duplicates by the grouping keys.
    // Lean proof: lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
    //   (repaired_distinct_over_group_by_nodup,
    //    cpp_distinct_over_group_by_skips_expr_key_bug)
    built.Add(Rule(
        "distinct_over_group_by", Distinct(Aggregation(Any(), "agg")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          (void)expression;
          const Group& agg_group = memo.Get(bindings.at("agg"));
          for (const LogicalExpression& agg : agg_group.expressions) {
            if (agg.operation != LogicalOperator::kAggregation) {
              continue;
            }
            bool refs_group = false;
            for (GroupId c : agg.children) {
              if (c == group) {
                refs_group = true;
                break;
              }
            }
            if (refs_group) {
              continue;
            }
            // DISTINCT is redundant over GROUP BY ONLY when the projected
            // targets include EVERY grouping key (including computed keys such
            // as `t.b + 1`; skipping non-column keys would drop DISTINCT when
            // two distinct groups share the projected plain-column prefix).
            // When both spellings are present, AddExpression makes
            // grouping_sets authoritative for the emitted rows and keeps
            // partition_by only as partitioning metadata (the aggregation
            // implementation likewise ignores it). Therefore partition_by is
            // the fallback key list only for the legacy partition_by-only
            // spelling; adding its keys here would demand columns that do not
            // contribute to row uniqueness and keep a genuinely redundant
            // DISTINCT.
            const auto& keys = agg.grouping_sets.empty() ? agg.partition_by
                                                         : agg.grouping_sets;
            if (keys.empty()) {
              continue;
            }
            const auto matches_key = [](const Expression& key,
                                        const Expression& proj) {
              if (!key || !proj) {
                return false;
              }
              if (key->Type() == TypeTag::kColumnValue &&
                  proj->Type() == TypeTag::kColumnValue) {
                const ColumnName& kc = key->AsColumnValue().GetColumnName();
                const ColumnName& pc = proj->AsColumnValue().GetColumnName();
                return kc == pc || ((kc.schema.empty() || pc.schema.empty()) &&
                                    kc.name == pc.name);
              }
              if (key.get() == proj.get()) {
                return true;
              }
              return key->ToString() == proj->ToString();
            };
            // Every grouping key must map to a DISTINCT projected target: one
            // target that happens to match two keys does NOT prove both keys
            // are projected (GROUP BY a,b with targets [a,a] would otherwise
            // collapse groups (a=1,b=1) and (a=1,b=2)). Give each key its own
            // as-yet-unused target so a single heavy-hitter column cannot be
            // counted twice.
            std::vector<bool> target_used(agg.target_list.size(), false);
            size_t seen = 0;
            for (const auto& g : keys) {
              if (!g) continue;  // NOLINT(readability-braces-around-statements)
              bool matched = false;
              for (size_t j = 0; j < agg.target_list.size(); ++j) {
                if (target_used[j]) {
                  continue;
                }
                if (matches_key(g, agg.target_list[j].expression)) {
                  target_used[j] = true;
                  matched = true;
                  ++seen;
                  break;
                }
              }
              if (!matched) {
                break;
              }
            }
            if (seen != keys.size()) {
              continue;
            }
            memo.AddExpression(group, agg);
            return;
          }
        },
        LogicalOperator::kDistinct));

    // push_projection_through_aggregation: Projection(Aggregate(X)) ->
    //   Aggregate(Projection(X)) when projection only references grouping
    //   keys and aggregate results. This is a conservative version that
    //   only fires when all projection targets are simple column references.
    // Lean proof: lean/TinylambOpt/ScalarOverflowAndCoreAlgebra.lean
    //   (repaired_push_projection_through_aggregation_sound,
    //    cpp_push_proj_through_agg_prunes_having_col_bug)
    built.Add(Rule(
        "push_projection_through_aggregation",
        Projection(Aggregation(Any(), "agg")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.target_list.empty()) {
            return;
          }
          for (const auto& target : expression.target_list) {
            if (!target.expression ||
                target.expression->Type() != TypeTag::kColumnValue) {
              return;
            }
          }
          const GroupId agg_id = bindings.at("agg");
          if (agg_id == group) {
            return;
          }
          const Group& agg_group = memo.Get(agg_id);
          for (const LogicalExpression& agg : agg_group.expressions) {
            if (agg.operation != LogicalOperator::kAggregation ||
                agg.children.empty() || agg.children[0] == agg_id ||
                agg.children[0] == group) {
              continue;
            }
            const GroupId agg_child = agg.children[0];
            // Fixpoint guard: the aggregation input is already this rule's
            // pruning projection; pruning it again only nests projections.
            if (memo.Get(agg_child).tag.starts_with("proj_below_agg:")) {
              continue;
            }
            // The derived-group tag must identify the meaning, not just the
            // rule: a bare count-style tag would collide across distinct
            // (outer, aggregation) target lists over the same relations and
            // pollute one group with another site's projection.
            // ...and the input: the per-branch aggregates of a union split
            // share both target lists, so without the child id every
            // branch's pushed projection landed in one group.
            // Length-prefix the names/expressions (TargetListFingerprint):
            // quoted identifiers and string literals may contain '=' or ';',
            // so the previous raw concatenation could collide two different
            // target lists into one derived group.
            std::string tag =
                "proj_below_agg:" + GroupIdsTag({agg_child}) +
                "|proj:" + TargetListFingerprint(expression.target_list) +
                "|agg:" + TargetListFingerprint(agg.target_list);
            std::unordered_set<ColumnName> needed_cols;
            const auto collect_needed = [&](const Expression& e) {
              if (!e) {
                return;
              }
              for (const auto& c : e->TouchedColumns()) {
                if (c.name != "*") {
                  needed_cols.insert(c);
                }
              }
            };
            for (const auto& g : agg.grouping_sets) {
              collect_needed(g);
            }
            // partition_by is partitioning metadata once grouping_sets is
            // present (AddExpression promotes the legacy partition_by-only
            // spelling into grouping_sets), and the aggregation
            // implementation ignores it. Carrying its columns through the
            // pushed-down projection would only widen the aggregation input.
            for (const auto& t : agg.target_list) {
              collect_needed(t.expression);
            }
            if (agg.predicate) {
              collect_needed(*agg.predicate);
              if (*agg.predicate) {
                tag += "|having=" + (*agg.predicate)->ToString();
              }
            }
            if (needed_cols.empty()) {
              continue;
            }
            std::vector<ColumnName> sorted_cols(needed_cols.begin(),
                                                needed_cols.end());
            std::ranges::sort(sorted_cols,
                              [](const ColumnName& a, const ColumnName& b) {
                                // Compare components without allocating two
                                // temporary strings per comparison.
                                if (a.schema != b.schema) {
                                  return a.schema < b.schema;
                                }
                                return a.name < b.name;
                              });
            std::vector<NamedExpression> below_targets;
            below_targets.reserve(sorted_cols.size());
            for (const auto& col : sorted_cols) {
              // Empty alias keeps the full qualified ColumnName + NOT NULL
              // constraints in ProjectionPlan::GenerateSchema() so `t1.x` and
              // `t2.x` never collide as unqualified `x`.
              below_targets.emplace_back("", ColumnValueExp(col));
            }

            const GroupId proj_below =
                memo.EnsureDerivedGroup(memo.Get(agg_child).relations, tag);
            const GroupId new_agg = memo.EnsureDerivedGroup(
                memo.Get(agg_child).relations, tag + "|agg");
            InheritBranchLocal(memo, proj_below, group);
            InheritBranchLocal(memo, new_agg, group);
            if (proj_below != agg_child && proj_below != group &&
                new_agg != agg_id && new_agg != group) {
              memo.AddExpression(
                  proj_below,
                  LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {agg_child},
                                    .target_list = std::move(below_targets)});
              memo.AddExpression(
                  new_agg, LogicalExpression{
                               .operation = LogicalOperator::kAggregation,
                               .children = {proj_below},
                               .predicate = agg.predicate,
                               .target_list = agg.target_list,
                               .output_schema = agg.output_schema,
                               // Keep exactly one grouping spelling:
                               // Memo::AddExpression treats grouping_sets
                               // as authoritative when both are present,
                               // and copying both here would re-create
                               // that ambiguous state on every rewrite.
                               .partition_by = agg.grouping_sets.empty()
                                                   ? agg.partition_by
                                                   : std::vector<Expression>{},
                               .grouping_sets = agg.grouping_sets});
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {new_agg},
                                    .target_list = expression.target_list,
                                    .output_schema = expression.output_schema});
            }
            return;
          }
        },
        LogicalOperator::kProjection));

    // limit_push_through_sort: Limit(Sort(X)) -> TopN(X).  LIMIT n OVER
    // ORDER BY means "the n smallest"; a Limit pushed BELOW the sort would
    // instead mean "sort an arbitrary n input rows" -- a cheaper but WRONG
    // plan the cost model would prefer.  TopN is the sound fusion, so the
    // rule now only ever produces that.  OFFSET cannot be pushed below the
    // sort (it must skip post-sort rows), so offset != 0 does not fire.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (limit_push_through_sort_sound, naive_limit_below_sort_unsound)
    built.Add(Rule(
        "limit_push_through_sort", Limit(Sort(Any(), "sort")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.limit_count == 0 || expression.limit_offset != 0) {
            return;
          }
          const GroupId sort_group_id = bindings.at("sort");
          const Group& sort_group = memo.Get(sort_group_id);
          for (const LogicalExpression& sort : sort_group.expressions) {
            if (sort.operation != LogicalOperator::kSort ||
                sort.children.size() != 1 || sort.children[0] == group) {
              continue;
            }
            // Collation is carried by the key expressions themselves (a
            // COLLATE wrapper is part of the expression tree); the physical
            // TopN rule derives each key's collation with
            // CollationOfExpression(target_list[i].expression). Copying the
            // sort's target_list verbatim therefore keeps the ordering
            // contract intact -- there is no separate logical collation field
            // to copy here.
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kTopN,
                                  .children = sort.children,
                                  .target_list = sort.target_list,
                                  .sort_ascending = sort.sort_ascending,
                                  .sort_nulls_first = sort.sort_nulls_first,
                                  .limit_count = expression.limit_count,
                                  .limit_offset = 0,
                                  .with_ties = expression.with_ties,
                                  .output_schema = sort.output_schema});
            return;
          }
        },
        LogicalOperator::kLimit));

    // limit_prefix_{unordered,ordered}_window: the safe exception for
    // pushing a Limit below a Window: in general, truncating the input
    // changes partition-relative computations even though a window preserves
    // rows.
    //
    // The engine's window emits rows in child order and scatters per-row
    // values back to their original positions, and a Limit truncates the
    // emitted stream at a fixed prefix.  So Window(Limit(X)) keeps exactly
    // the rows Limit(Window(X)) emits, and every surviving row's value is
    // unchanged when (a) the window call reads only rows at or before the
    // survivor in partition order (ranking calls; explicit ROWS frames
    // bounded by CURRENT ROW) and (b) the truncated suffix cannot hold a
    // row that earlier in partition order either by having no order keys at
    // all (partition order IS input order) or by a child sort that
    // implements the spec exactly, fused into a TopN.  WITH TIES keeps peers
    // of the boundary row and is refused; OFFSET is a wider prefix cut and
    // is allowed.  A nested window layer under the transformed one is
    // refused (its stability would need the same gate recursively).
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (limit_prefix_window_sound)
    built.Add(Rule(
        "limit_prefix_unordered_window", Limit(Window(Any("input"), "window")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.with_ties || expression.limit_count == 0) {
            return;
          }
          const GroupId window_group_id = bindings.at("window");
          if (window_group_id == group ||
              memo.Get(window_group_id)
                  .tag.starts_with("window-prefix-window:")) {
            return;
          }
          for (const LogicalExpression& window :
               memo.Get(window_group_id).expressions) {
            if (window.operation != LogicalOperator::kWindow ||
                window.children.size() != 1 || window.children[0] == group) {
              continue;
            }
            const GroupId input_id = window.children[0];
            const auto gate = WindowPrefixGate(window);
            // This rule is the `order_terms == 0` half; the ordered rule below
            // requires `order_terms != 0`. A nullopt gate (e.g. a window whose
            // ORDER BY syntax the gate cannot interpret) makes both rules
            // decline silently -- intentionally conservative, since neither
            // rewrite is sound without a proven spec, and the original
            // ordered plan remains available in the memo.
            if (!gate.has_value() || !gate->stable || gate->order_terms != 0 ||
                memo.Get(input_id).tag.starts_with("window-prefix-limit:") ||
                ReachableChildHasWindow(memo, input_id)) {
              continue;
            }
            std::string signature = GroupIdsTag({input_id}) + gate->spec +
                                    gate->identity + WindowNodeIdentity(window);
            AppendInteger(signature, expression.limit_count);
            signature += ':';
            AppendInteger(signature, expression.limit_offset);
            // The inner cut is a PREFIX: the window must still number the
            // OFFSET rows the outer Limit later skips, so keep offset+count
            // rows from the start and let only the outer Limit apply OFFSET.
            size_t prefix_rows = 0;
            if (__builtin_add_overflow(expression.limit_count,
                                       expression.limit_offset, &prefix_rows)) {
              continue;
            }
            // Check overflow before creating a derived group: otherwise a
            // rejected conversion leaves an empty group keyed by this limit
            // signature in the memo on every attempt.
            const GroupId limited =
                memo.EnsureDerivedGroup(memo.Get(input_id).relations,
                                        "window-prefix-limit:" + signature);
            if (limited == group || limited == input_id) {
              continue;
            }
            memo.AddExpression(
                limited, LogicalExpression{.operation = LogicalOperator::kLimit,
                                           .children = {input_id},
                                           .limit_count = prefix_rows,
                                           .limit_offset = 0});
            const GroupId windowed =
                memo.EnsureDerivedGroup(memo.Get(input_id).relations,
                                        "window-prefix-window:" + signature);
            // The new window must not fold back into the source window group
            // nor into the prefix/limit group it is built on: a chained rule
            // may already have claimed this signature. Otherwise a Window
            // alternative gets added to the original group ("one group, one
            // meaning") and the search can diverge.
            if (windowed == group || windowed == window_group_id ||
                windowed == input_id || windowed == limited) {
              continue;
            }
            memo.AddExpression(
                windowed,
                LogicalExpression{.operation = LogicalOperator::kWindow,
                                  .children = {limited},
                                  .target_list = window.target_list,
                                  .output_schema = window.output_schema,
                                  .partition_by = window.partition_by});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kLimit,
                                  .children = {windowed},
                                  .limit_count = expression.limit_count,
                                  .limit_offset = expression.limit_offset});
          }
        },
        LogicalOperator::kLimit));

    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (limit_prefix_window_sound)
    built.Add(Rule(
        "limit_prefix_ordered_window",
        Limit(Window(Sort(Any(), "sort"), "window")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.with_ties || expression.limit_count == 0) {
            return;
          }
          const GroupId sort_group_id = bindings.at("sort");
          if (sort_group_id == group ||
              memo.Get(sort_group_id).tag.starts_with("window-prefix-limit:")) {
            return;
          }
          const GroupId window_group_id = bindings.at("window");
          if (window_group_id == group ||
              memo.Get(window_group_id)
                  .tag.starts_with("window-prefix-window:")) {
            return;
          }
          for (const LogicalExpression& window :
               memo.Get(window_group_id).expressions) {
            if (window.operation != LogicalOperator::kWindow ||
                window.children.size() != 1 ||
                window.children[0] != sort_group_id) {
              continue;
            }
            const auto gate = WindowPrefixGate(window);
            if (!gate.has_value() || !gate->stable || gate->order_terms == 0 ||
                ReachableChildHasWindow(memo, sort_group_id)) {
              continue;
            }
            const WindowFunctionCallExpression* reference = nullptr;
            for (const NamedExpression& target : window.target_list) {
              if (target.expression) {
                reference =
                    &target.expression->AsWindowFunctionCallExpression();
                break;
              }
            }
            if (reference == nullptr) {
              continue;
            }
            const LogicalExpression* sort_node = nullptr;
            for (const LogicalExpression& sort :
                 memo.Get(sort_group_id).expressions) {
              if (sort.operation == LogicalOperator::kSort &&
                  sort.children.size() == 1 && sort.children[0] != group &&
                  SortDeliversWindowSpec(sort, *reference)) {
                sort_node = &sort;
                break;
              }
            }
            if (sort_node == nullptr) {
              continue;
            }
            std::string signature =
                GroupIdsTag({window_group_id, sort_group_id}) + gate->spec +
                gate->identity + WindowNodeIdentity(window);
            // A group can hold several Sort/Window alternatives with the same
            // spec but different outputs. Mix the *selected* alternatives into
            // the tag so they never land in one derived group.
            for (const LogicalExpression* chosen : {&window, sort_node}) {
              const std::string fp = chosen->Fingerprint();
              AppendInteger(signature, fp.size());
              signature.push_back('/');
              signature.append(fp);
            }
            AppendInteger(signature, expression.limit_count);
            signature += ':';
            AppendInteger(signature, expression.limit_offset);
            // Prefix cut: keep offset+count rows; OFFSET is applied once, by
            // the outer Limit (see limit_prefix_unordered_window).
            size_t prefix_rows = 0;
            if (__builtin_add_overflow(expression.limit_count,
                                       expression.limit_offset, &prefix_rows)) {
              continue;
            }
            // Refuse overflow before creating a derived group so a failed
            // conversion does not leave an empty group behind.
            const GroupId limited =
                memo.EnsureDerivedGroup(memo.Get(window_group_id).relations,
                                        "window-prefix-limit:" + signature);
            if (limited == group || limited == window_group_id ||
                limited == sort_group_id) {
              continue;
            }
            memo.AddExpression(
                limited, LogicalExpression{
                             .operation = LogicalOperator::kTopN,
                             .children = sort_node->children,
                             .target_list = sort_node->target_list,
                             .sort_ascending = sort_node->sort_ascending,
                             .sort_nulls_first = sort_node->sort_nulls_first,
                             .limit_count = prefix_rows,
                             .limit_offset = 0,
                             .with_ties = false});
            const GroupId windowed =
                memo.EnsureDerivedGroup(memo.Get(window_group_id).relations,
                                        "window-prefix-window:" + signature);
            // Same collision guard as the unordered rule: the rewritten
            // window must stay distinct from every group it derives from.
            if (windowed == group || windowed == window_group_id ||
                windowed == sort_group_id || windowed == limited) {
              continue;
            }
            memo.AddExpression(
                windowed,
                LogicalExpression{.operation = LogicalOperator::kWindow,
                                  .children = {limited},
                                  .target_list = window.target_list,
                                  .output_schema = window.output_schema,
                                  .partition_by = window.partition_by});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kLimit,
                                  .children = {windowed},
                                  .limit_count = expression.limit_count,
                                  .limit_offset = expression.limit_offset});
          }
        },
        LogicalOperator::kLimit));

    // push_filter_through_sort: Selection(Sort(X)) -> Sort(Selection(X))
    // when the selection predicate references only the child's columns.
    // The "references only the child's columns" side holds unconditionally:
    // Sort is schema-preserving (its output schema is the child's), so any
    // column the predicate can name is already available below the sort.
    // No explicit check is needed, and adding one would only reject
    // constant-only predicates.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (push_filter_through_sort_perm_sound)
    built.Add(Rule(
        "push_filter_through_sort", Selection(Sort(Any(), "sort")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate) {
            return;
          }
          const GroupId sort_group_id = bindings.at("sort");
          const Group& sort_group = memo.Get(sort_group_id);
          for (const LogicalExpression& sort : sort_group.expressions) {
            if (sort.operation != LogicalOperator::kSort ||
                sort.children.empty()) {
              continue;
            }
            const GroupId input_id = sort.children[0];
            const GroupId filtered = memo.EnsureDerivedGroup(
                memo.Get(input_id).relations,
                "filter-before-sort:" + GroupIdsTag({input_id}) +
                    (*expression.predicate)->ToString());
            if (filtered == group || filtered == input_id) {
              continue;
            }
            InheritBranchLocal(memo, filtered, group);
            memo.AddExpression(
                filtered,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {input_id},
                                  .predicate = expression.predicate});
            // Sort wraps the Selection.
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSort,
                                  .children = {filtered},
                                  .target_list = sort.target_list,
                                  .sort_ascending = sort.sort_ascending,
                                  .sort_nulls_first = sort.sort_nulls_first,
                                  .output_schema = sort.output_schema});
            return;
          }
        },
        LogicalOperator::kSelection));

    // eliminate_sort_under_unordered_consumer: Aggregation(Sort(X)) ->
    // Aggregation(X) when the aggregation has no order-sensitive
    // requirements. X is the Sort's child group, reused verbatim as the new
    // Aggregation's input; the rewrite does not rebuild any sort node.
    // The payload (grouping sets, partition, schema) is
    // copied verbatim; dropping the grouping would turn a GROUP BY
    // aggregate into a scalar one, and order-sensitive aggregates
    // (string_agg / array_agg / WITHIN GROUP / ANY_VALUE / sketches) could
    // observe a different input order after the Sort disappears.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (repaired_elim_sort_under_agg_sound,
    //    cpp_elim_sort_under_agg_drops_having_bug)
    built.Add(Rule(
        "eliminate_sort_under_unordered_consumer",
        Aggregation(Sort(Any(), "inner")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const auto expr_order_insensitive =
              [](const auto& self, const Expression& expr) -> bool {
            if (!expr) {
              return true;
            }
            if (expr->Type() == TypeTag::kAggregateExp) {
              const auto& aggregate = dynamic_cast<const AggregateExpression&>(
                  *expr);  // NOLINT(cppcoreguidelines-pro-type-static-cast-downcast)
              if (!aggregate.InnerOrderBy().empty()) {
                return false;  // WITHIN GROUP orders its own input.
              }
              switch (aggregate.GetType()) {
                case AggregationType::kCount:
                case AggregationType::kSum:
                case AggregationType::kAvg:
                case AggregationType::kMin:
                case AggregationType::kMax:
                case AggregationType::kLogicalAnd:
                case AggregationType::kLogicalOr:
                case AggregationType::kCountIf:
                case AggregationType::kVarSamp:
                case AggregationType::kVarPop:
                case AggregationType::kStddevSamp:
                case AggregationType::kStddevPop:
                case AggregationType::kCovarSamp:
                case AggregationType::kCovarPop:
                case AggregationType::kCorr:
                case AggregationType::kBitAnd:
                case AggregationType::kBitOr:
                case AggregationType::kBitXor:
                case AggregationType::kApproxCountDistinct:
                case AggregationType::kMode:
                case AggregationType::kRegrSlope:
                case AggregationType::kRegrIntercept:
                case AggregationType::kRegrCount:
                case AggregationType::kRegrR2:
                case AggregationType::kRegrAvgX:
                case AggregationType::kRegrAvgY:
                case AggregationType::kRegrSxx:
                case AggregationType::kRegrSyy:
                case AggregationType::kRegrSxy:
                  break;
                default:
                  return false;
              }
            }
            return std::ranges::all_of(
                ExpressionChildren(expr),
                [&](const Expression& child) { return self(self, child); });
          };
          const auto order_insensitive = [&](const LogicalExpression& agg) {
            if (agg.predicate && *agg.predicate &&
                !expr_order_insensitive(expr_order_insensitive,
                                        *agg.predicate)) {
              return false;
            }
            return std::ranges::all_of(
                agg.target_list, [&](const NamedExpression& target) {
                  return expr_order_insensitive(expr_order_insensitive,
                                                target.expression);
                });
          };
          if (!order_insensitive(expression)) {
            return;
          }
          const Group& inner_group = memo.Get(bindings.at("inner"));
          for (const LogicalExpression& inner : inner_group.expressions) {
            if (inner.operation != LogicalOperator::kSort ||
                inner.children.empty() || inner.children[0] == group) {
              continue;
            }
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kAggregation,
                                  .children = inner.children,
                                  .predicate = expression.predicate,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema,
                                  .partition_by = expression.partition_by,
                                  .grouping_sets = expression.grouping_sets});
          }
        },
        LogicalOperator::kAggregation));

    // distinct_over_distinct: Distinct(Distinct(X)) -> Distinct(X)
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (distinct_over_distinct_sound)
    built.Add(Rule(
        "distinct_over_distinct", Distinct(Distinct(Any(), "inner")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          (void)expression;
          const Group& inner_group = memo.Get(bindings.at("inner"));
          for (const LogicalExpression& inner : inner_group.expressions) {
            if (inner.operation != LogicalOperator::kDistinct ||
                inner.children.empty() || inner.children[0] == group) {
              continue;
            }
            memo.AddExpression(group, inner);
            return;
          }
        },
        LogicalOperator::kDistinct));

    // cross_to_inner_with_predicate: Selection(CrossJoin(L, R), p) ->
    // Join(L, R, p).  Sound for ANY p: sigma_p(L x R) is definitionally the
    // inner join on p, whether or not p references both sides (a one-sided
    // or constant p just makes a trivial join condition; pushdown rules
    // handle it from there).  No both-sides inspection is needed.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (cross_and_empty_join_simplification_sound)
    built.Add(Rule(
        "cross_to_inner_with_predicate",
        Selection(CrossJoin(Any("left"), Any("right"))),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (!expression.predicate) {
            return;
          }
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kJoin,
                                       .children = {bindings.at("left"),
                                                    bindings.at("right")},
                                       .predicate = expression.predicate});
        },
        LogicalOperator::kSelection));

    // join_empty_simplification: Join/CrossJoin with an Empty child -> Empty
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (cross_and_empty_join_simplification_sound)
    built.Add(Rule(
        "join_empty_simplification", Pattern::Any(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kJoin &&
              expression.operation != LogicalOperator::kCrossJoin &&
              expression.operation != LogicalOperator::kSemiJoin &&
              expression.operation != LogicalOperator::kAntiJoin) {
            return;
          }
          if (expression.children.size() < 2) {
            return;
          }
          const auto is_empty = [&](GroupId child) {
            return std::ranges::any_of(memo.Get(child).expressions,
                                       [](const LogicalExpression& candidate) {
                                         return candidate.operation ==
                                                LogicalOperator::kEmpty;
                                       });
          };
          if (is_empty(expression.children[0]) ||
              (expression.operation != LogicalOperator::kAntiJoin &&
               is_empty(expression.children[1]))) {
            const GroupId base = memo.EnsureGroup(memo.Get(group).relations);
            if (base != group) {
              memo.AddExpression(
                  group, LogicalExpression{.operation = LogicalOperator::kEmpty,
                                           .children = {base}});
            }
          }
        },
        {LogicalOperator::kJoin, LogicalOperator::kCrossJoin,
         LogicalOperator::kSemiJoin, LogicalOperator::kAntiJoin}));

    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (repaired_intersect_to_semijoin_sound,
    //   repaired_except_to_antijoin_sound,
    //    cpp_intersect_except_nan_isNotDistinctFrom_bug)
    built.Add(Rule(
        "setop_to_existence_join", Pattern::Any(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const bool intersect =
              expression.operation == LogicalOperator::kIntersect;
          if ((!intersect &&
               expression.operation != LogicalOperator::kExcept) ||
              expression.children.size() != 2) {
            return;
          }
          const GroupId left = expression.children[0];
          const GroupId right = expression.children[1];
          const Group& left_group = memo.Get(left);
          const Group& right_group = memo.Get(right);
          std::vector<std::string> intersection;
          std::ranges::set_intersection(left_group.relations,
                                        right_group.relations,
                                        std::back_inserter(intersection));
          if (!intersection.empty() ||
              UnionRelations(left_group.relations, right_group.relations) !=
                  memo.Get(group).relations) {
            return;
          }
          const Expression equality_predicate =
              BuildEqualityOnAllColumns(memo, expression, left, right);
          if (!equality_predicate) {
            return;
          }
          // Both joins preserve left multiplicity. DISTINCT is mandatory,
          // and the operation and child IDs must distinguish memo groups.
          const std::string tag =
              (intersect ? "intersect-semi:" : "except-anti:") +
              ChildGroupIdsFingerprint(expression.children) +
              TargetListFingerprint(expression.target_list) + ":" +
              (expression.predicate && *expression.predicate
                   ? (*expression.predicate)->ToString()
                   : std::string("null"));
          const GroupId join_group =
              memo.EnsureDerivedGroup(memo.Get(group).relations, tag);
          if (join_group == group || join_group == left ||
              join_group == right) {
            return;
          }
          memo.AddExpression(
              join_group,
              LogicalExpression{.operation = intersect
                                                 ? LogicalOperator::kSemiJoin
                                                 : LogicalOperator::kAntiJoin,
                                .children = {left, right},
                                .predicate = equality_predicate,
                                .target_list = expression.target_list,
                                .output_schema = expression.output_schema});
          memo.AddExpression(
              group, LogicalExpression{.operation = LogicalOperator::kDistinct,
                                       .children = {join_group}});
        },
        {LogicalOperator::kIntersect, LogicalOperator::kExcept}));

    // distinct_and_group_by_interchange: Convert Distinct(Projection(X)) to
    // Aggregation(X, GROUP BY projection_columns) as an alternative
    // representation for hash aggregation.
    // Lean proof: lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
    //   (repaired_distinct_over_group_by_nodup,
    //    cpp_distinct_over_group_by_skips_expr_key_bug)
    built.Add(Rule(
        "distinct_and_group_by_interchange", Pattern::Any(),
        [](const Bindings&, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation == LogicalOperator::kDistinct &&
              expression.children.size() == 1) {
            const Group& inner_group = memo.Get(expression.children[0]);
            for (const LogicalExpression& inner : inner_group.expressions) {
              if (inner.operation != LogicalOperator::kProjection ||
                  inner.children.size() != 1 || inner.children[0] == group ||
                  inner.target_list.empty()) {
                continue;
              }
              std::vector<Expression> grouping;
              grouping.reserve(inner.target_list.size());
              for (const auto& item : inner.target_list) {
                grouping.push_back(item.expression);
              }
              LogicalExpression aggregation;
              aggregation.operation = LogicalOperator::kAggregation;
              aggregation.children = inner.children;
              aggregation.target_list = inner.target_list;
              aggregation.output_schema = inner.output_schema;
              aggregation.grouping_sets = std::move(grouping);
              memo.AddExpression(group, std::move(aggregation));
            }
          } else if (expression.operation == LogicalOperator::kAggregation &&
                     expression.children.size() == 1 &&
                     !expression.target_list.empty() &&
                     !expression.grouping_sets.empty() &&
                     !(expression.predicate && *expression.predicate)) {
            bool has_agg = false;
            for (const auto& item : expression.target_list) {
              if (ContainsAggregate(item.expression)) {
                has_agg = true;
                break;
              }
            }
            if (!has_agg) {
              // Only interchange back to Distinct(Projection(X)) when EVERY
              // grouping key (including computed keys) survives the projection
              // AND every projected target is a grouping key; otherwise
              // Distinct(Projection(X)) groups at a different granularity.
              const auto matches_key = [](const Expression& key,
                                          const Expression& proj) {
                if (!key || !proj) {
                  return false;
                }
                if (key->Type() == TypeTag::kColumnValue &&
                    proj->Type() == TypeTag::kColumnValue) {
                  const ColumnName& kc = key->AsColumnValue().GetColumnName();
                  const ColumnName& pc = proj->AsColumnValue().GetColumnName();
                  return kc == pc ||
                         ((kc.schema.empty() || pc.schema.empty()) &&
                          kc.name == pc.name);
                }
                if (key.get() == proj.get()) {
                  return true;
                }
                return key->ToString() == proj->ToString();
              };
              const bool all_grouping_projected = std::ranges::all_of(
                  expression.grouping_sets, [&](const Expression& g) {
                    return g && std::ranges::any_of(
                                    expression.target_list,
                                    [&](const NamedExpression& t) {
                                      return matches_key(g, t.expression);
                                    });
                  });
              const bool all_targets_are_keys = std::ranges::all_of(
                  expression.target_list, [&](const NamedExpression& t) {
                    return t.expression &&
                           std::ranges::any_of(expression.grouping_sets,
                                               [&](const Expression& g) {
                                                 return matches_key(
                                                     g, t.expression);
                                               });
                  });
              if (!all_grouping_projected || !all_targets_are_keys) {
                return;
              }
              const GroupId child = expression.children[0];
              // Content-addressed (D1): a tag carrying only the target
              // count let every group-by-only Aggregation over the same
              // relation set share one projection group -- e.g. the two
              // per-branch aggregates aggregate_union_transpose builds over
              // an or_to_union split -- so each branch's Distinct could pick
              // the OTHER branch's rows and the union lost one partition.
              const GroupId proj_group = memo.EnsureDerivedGroup(
                  memo.Get(child).relations,
                  "distinct-group-by-proj:" + std::to_string(child) + ":" +
                      TargetListFingerprint(expression.target_list));
              if (proj_group == group || proj_group == child) {
                return;
              }
              memo.AddExpression(
                  proj_group,
                  LogicalExpression{.operation = LogicalOperator::kProjection,
                                    .children = {child},
                                    .target_list = expression.target_list,
                                    .output_schema = expression.output_schema});
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kDistinct,
                                    .children = {proj_group}});
            }
          }
        },
        {LogicalOperator::kDistinct, LogicalOperator::kAggregation}));

    // self_join_elimination: When Join(T1, T2) joins the same table on its
    // primary key / unique key with identical predicates and schema projection,
    // eliminate redundant scan.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (self_join_elimination_sound, self_join_elim_nullable_unique_bug)
    built.Add(Rule(
        "self_join_elimination", Join(Any("left"), Any("right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kJoin ||
              expression.children.size() != 2) {
            return;
          }
          const GroupId left_id = bindings.at("left");
          const GroupId right_id = bindings.at("right");
          const Group& left_group = memo.Get(left_id);
          const Group& right_group = memo.Get(right_id);
          if (left_group.relations.size() != 1 ||
              right_group.relations.size() != 1) {
            return;
          }
          const std::string& r1 = left_group.relations.front();
          const std::string& r2 = right_group.relations.front();

          std::string t1 = r1;
          std::string t2 = r2;
          for (const auto& expr : left_group.expressions) {
            if (expr.operation == LogicalOperator::kScan &&
                !expr.table.empty()) {
              t1 = expr.table;
              break;
            }
          }
          for (const auto& expr : right_group.expressions) {
            if (expr.operation == LogicalOperator::kScan &&
                !expr.table.empty()) {
              t2 = expr.table;
              break;
            }
          }

          // Require an exact table match here, not the alias-stripping
          // IsSameTable: distinct real tables such as `orders` and
          // `orders_1` must never be conflated (the alias forms t1_1/t1_2
          // still match because both scans name the same real table).
          if (t1 != t2) {
            return;
          }

          if (!AreFiltersEquivalent(left_group.filter, r1, right_group.filter,
                                    r2)) {
            return;
          }

          // The join condition must be EXACTLY a key equality whose column
          // carries a UNIQUE/PRIMARY KEY constraint in the (shared) table
          // schema; otherwise the join multiplies rows and eliminating it
          // would change results.  Uniqueness is looked up under the left
          // relation's name: both sides scan the same table.
          const std::optional<std::string> unique_key = SingleUniqueKeyEquality(
              memo, expression.predicate.value_or(Expression()), r1, r2, r1);
          if (!unique_key.has_value()) {
            return;
          }
          // INNER JOIN drops NULL-key rows (they never match), but the bare
          // scan this rule installs returns them.  A nullable UNIQUE column
          // still admits duplicate NULLs, so the rewrite is only safe when
          // the key is declared NOT NULL (or PRIMARY KEY).
          if (!ColumnIsDeclaredNonNull(memo, r1, ColumnName("", *unique_key))) {
            return;
          }
          // DOUBLE keys containing NaN fail `NaN = NaN` in the inner join
          // while surviving in the single scan.
          if (const std::optional<ValueType> key_type =
                  ResolveMemoColumnType(memo, ColumnName(r1, *unique_key));
              key_type.has_value() && *key_type == ValueType::kDouble) {
            return;
          }
          // The replacement is a single scan of the left table: the join's
          // own target list must not reference the eliminated right side.
          for (const NamedExpression& target : expression.target_list) {
            if (!target.expression) {
              continue;
            }
            for (const ColumnName& column :
                 target.expression->TouchedColumns()) {
              if (!column.schema.empty() && column.schema == r2) {
                return;
              }
              // Both sides scan the same table, so every column name exists
              // on both sides. An unqualified reference therefore may resolve
              // to the eliminated right scan; refuse the rewrite instead of
              // silently binding it to the left scan.
              if (column.schema.empty() && !column.name.empty() &&
                  column.name != "*") {
                return;
              }
            }
          }

          if (!left_group.filter) {
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kScan,
                                  .table = t1,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema});
          } else {
            const GroupId scan_group = memo.EnsureDerivedGroup(
                memo.Get(group).relations,
                "self_join_scan:" + t1 + ":" +
                    ExpressionIdentity(left_group.filter));
            if (scan_group == group) {
              return;
            }
            memo.AddExpression(
                scan_group,
                LogicalExpression{.operation = LogicalOperator::kScan,
                                  .table = t1,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {scan_group},
                                  .predicate = left_group.filter,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kJoin));

    // unique_semi_to_inner: Convert SemiJoin(L, R, p) to InnerJoin(L, R, p)
    // when right side keys are unique (each left row then has at most one
    // match, so inner and semi keep the same multiplicity).  Uniqueness is
    // proven from the catalog-published schema: the predicate must be
    // exactly the key equality and the right-side column must carry a
    // UNIQUE/PRIMARY KEY constraint.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (unique_semi_to_inner_sound)
    built.Add(Rule(
        "unique_semi_to_inner", SemiJoin(Any("left"), Any("right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSemiJoin ||
              expression.children.size() != 2) {
            return;
          }
          const GroupId left_id = bindings.at("left");
          const GroupId right_id = bindings.at("right");
          const Group& left_group = memo.Get(left_id);
          const Group& right_group = memo.Get(right_id);
          if (right_group.relations.size() != 1 ||
              UnionRelations(left_group.relations, right_group.relations) !=
                  memo.Get(group).relations) {
            return;
          }
          if (expression.predicate) {
            std::string r_left = left_group.relations.empty()
                                     ? ""
                                     : left_group.relations.front();
            std::string r_right = right_group.relations.front();
            if (SingleUniqueKeyEquality(memo, *expression.predicate, r_left,
                                        r_right, r_right)) {
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {left_id, right_id},
                                    .predicate = expression.predicate,
                                    .target_list = expression.target_list,
                                    .output_schema = expression.output_schema});
            }
          }
        },
        LogicalOperator::kSemiJoin));

    // outer_to_anti_join: Convert LeftOuterJoin(L, R, p) followed by
    // Selection(R.key IS NULL [AND left_residual]) into AntiJoin(L, R, p)
    // (wrapped in Selection(left_residual) when left-only conjuncts remain).
    // Sound when R.key is declared NOT NULL OR when ON predicate p rejects
    // NULLs on R.key.
    // Lean proof: lean/TinylambOpt/OuterJoinToAntiJoin.lean
    //   (outer_to_anti_join_aggressive, outer_to_anti_join_equi_nullable_sound,
    //    bug_when_testing_non_join_nullable_col,
    //    bug_when_join_allows_null_match)
    built.Add(Rule(
        "outer_to_anti_join", Selection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSelection ||
              expression.children.size() != 1 || !expression.predicate ||
              !*expression.predicate) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          if (input_id == group ||
              (memo.Get(input_id).tag.starts_with("outer_to_anti_base:") ||
               memo.Get(input_id).tag.starts_with(
                   "outer_to_anti_base_thru:"))) {
            return;
          }
          if (std::ranges::any_of(memo.Get(input_id).expressions,
                                  [](const LogicalExpression& cand) {
                                    return cand.operation ==
                                           LogicalOperator::kAntiJoin;
                                  })) {
            return;
          }
          const std::vector<LogicalExpression> join_candidates =
              memo.Get(input_id).expressions;
          const std::vector<std::string> input_relations =
              memo.Get(input_id).relations;
          const Expression sel_predicate = *expression.predicate;
          const std::vector<NamedExpression> sel_targets =
              expression.target_list;
          const Schema sel_schema = expression.output_schema;

          for (const LogicalExpression& join_expr : join_candidates) {
            if (join_expr.operation != LogicalOperator::kOuterJoin ||
                join_expr.children.size() != 2 ||
                join_expr.join_type != 0) {  // 0 = LeftOuter
              continue;
            }
            const GroupId left_id = join_expr.children[0];
            const GroupId right_id = join_expr.children[1];
            const auto& left_rels_vec = memo.Get(left_id).relations;
            const auto& right_rels_vec = memo.Get(right_id).relations;
            const std::unordered_set<std::string> left_rels(
                left_rels_vec.begin(), left_rels_vec.end());
            const std::unordered_set<std::string> right_rels(
                right_rels_vec.begin(), right_rels_vec.end());

            size_t null_checks = 0;
            bool convertible = true;
            std::vector<Expression> left_residuals;
            for (const Expression& conjunct : SplitConjuncts(sel_predicate)) {
              if (!conjunct) {
                convertible = false;
                break;
              }
              if (conjunct->Type() == TypeTag::kUnaryExp &&
                  conjunct->AsUnaryExpression().Op() ==
                      UnaryOperation::kIsNull) {
                const Expression& child = conjunct->AsUnaryExpression().Child();
                if (child && child->Type() == TypeTag::kColumnValue) {
                  const ColumnName& col =
                      child->AsColumnValue().GetColumnName();
                  if (!col.schema.empty() && right_rels.contains(col.schema)) {
                    const auto& right_group = memo.Get(right_id);
                    const bool not_null_in_match =
                        right_group.logical_properties.IsNotNull(
                            col.ToString()) ||
                        (right_group.relations.size() == 1 &&
                         ColumnIsDeclaredNonNull(memo, col.schema, col)) ||
                        (join_expr.predicate && *join_expr.predicate &&
                         ExpressionRejectsNullsWhere(
                             *join_expr.predicate,
                             [&](const ColumnName& c) {
                               return c.schema == col.schema &&
                                      c.name == col.name;
                             },
                             /*bare_column_rejects_null=*/false));
                    if (not_null_in_match) {
                      ++null_checks;
                      continue;
                    }
                  }
                }
              }
              // Non-null-test conjunct: allowed as a preserved left-side
              // residual when pure, query/aggregate/window-free, and strictly
              // referencing left_rels.
              if (ContainsAggregate(conjunct) ||
                  TreeContainsWindowCall(conjunct) ||
                  !SafeToReduceEvaluationCount(conjunct)) {
                convertible = false;
                break;
              }
              const auto touched = conjunct->TouchedColumns();
              if (touched.empty() ||
                  !std::ranges::all_of(touched, [&](const ColumnName& c) {
                    return !c.schema.empty() && left_rels.contains(c.schema);
                  })) {
                convertible = false;
                break;
              }
              left_residuals.push_back(conjunct);
            }
            if (!convertible || null_checks == 0) {
              continue;
            }
            const std::vector<NamedExpression>& anti_targets =
                sel_targets.empty() ? join_expr.target_list : sel_targets;
            // AntiJoin emits only preserved-side (left) columns.  Refuse the
            // conversion when the published target list names right-side
            // columns (e.g. `SELECT b.v ... WHERE b.k IS NULL`): the same
            // right-column gate self_join_elimination applies before
            // replacing a join with a single-side scan.
            {
              bool targets_touch_right = false;
              for (const NamedExpression& target : anti_targets) {
                if (!target.expression) {
                  continue;
                }
                for (const ColumnName& column :
                     target.expression->TouchedColumns()) {
                  if (!column.schema.empty() &&
                      right_rels.contains(column.schema)) {
                    targets_touch_right = true;
                  }
                }
              }
              if (targets_touch_right) {
                continue;
              }
            }
            if (left_residuals.empty()) {
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kAntiJoin,
                                    .children = {left_id, right_id},
                                    .predicate = join_expr.predicate,
                                    .target_list = anti_targets,
                                    .output_schema = sel_schema});
            } else {
              const GroupId anti_group = memo.EnsureDerivedGroup(
                  input_relations,
                  "outer_to_anti_base:" + GroupIdsTag({left_id, right_id}) +
                      PredicateTag(join_expr.predicate));
              if (anti_group == group || anti_group == input_id) {
                continue;
              }
              InheritBranchLocal(memo, anti_group, group);
              memo.AddExpression(
                  anti_group,
                  LogicalExpression{.operation = LogicalOperator::kAntiJoin,
                                    .children = {left_id, right_id},
                                    .predicate = join_expr.predicate,
                                    .target_list = join_expr.target_list});
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {anti_group},
                                    .predicate = CanonicalizeConjuncts(
                                        CombineConjuncts(left_residuals)),
                                    .target_list = sel_targets,
                                    .output_schema = sel_schema});
            }
          }
        },
        LogicalOperator::kSelection));

    // right_to_left_outer_join: Normalize RightOuterJoin(L, R, p) ->
    // LeftOuterJoin(R, L, p).
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (right_to_left_outer_join_sound)
    built.Add(Rule(
        "right_to_left_outer_join", OuterJoin(Any("left"), Any("right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kOuterJoin ||
              expression.children.size() != 2) {
            return;
          }
          if (expression.join_type == 1) {  // 1 = RightOuter
            const GroupId left_id = bindings.at("left");
            const GroupId right_id = bindings.at("right");
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {right_id, left_id},
                                  .predicate = expression.predicate,
                                  .target_list = expression.target_list,
                                  .join_type = 0,  // 0 = LeftOuter
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kOuterJoin));

    // full_outer_join_decomposition: Decompose FullOuterJoin(L, R) into
    // UnionAll(LeftOuter(L, R), AntiJoin(R, L)) alternative.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (full_outer_join_decomposition_sound)
    built.Add(Rule(
        "full_outer_join_decomposition", OuterJoin(Any("left"), Any("right")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kOuterJoin ||
              expression.children.size() != 2) {
            return;
          }
          if (expression.join_type == 2) {  // 2 = FullOuter
            const GroupId left_id = bindings.at("left");
            const GroupId right_id = bindings.at("right");
            const auto schema_for = [&memo](GroupId child) {
              for (const LogicalExpression& child_expression :
                   memo.Get(child).expressions) {
                if (child_expression.output_schema.ColumnCount() != 0) {
                  return child_expression.output_schema;
                }
              }
              const std::vector<std::string>& relations =
                  memo.Get(child).relations;
              if (relations.size() != 1) {
                return Schema();
              }
              const auto found = memo.GetTableSchemas().find(relations.front());
              return found == memo.GetTableSchemas().end() ? Schema()
                                                           : found->second;
            };
            const auto qualify_singleton = [&memo](GroupId child,
                                                   Schema schema) {
              const std::vector<std::string>& relations =
                  memo.Get(child).relations;
              if (relations.size() != 1) {
                return schema;
              }
              std::vector<Column> columns;
              columns.reserve(schema.ColumnCount());
              for (size_t i = 0; i < schema.ColumnCount(); ++i) {
                Column column = schema.GetColumn(i);
                column.Name() =
                    ColumnName(relations.front(), column.Name().name);
                columns.push_back(std::move(column));
              }
              return Schema("", std::move(columns));
            };
            const Schema left_schema =
                qualify_singleton(left_id, schema_for(left_id));
            const Schema right_schema =
                qualify_singleton(right_id, schema_for(right_id));
            if (left_schema.ColumnCount() == 0 ||
                right_schema.ColumnCount() == 0) {
              return;
            }
            const Schema full_schema = left_schema + right_schema;
            std::vector<NamedExpression> padded_targets;
            padded_targets.reserve(static_cast<size_t>(
                left_schema.ColumnCount() + right_schema.ColumnCount()));
            for (size_t i = 0; i < left_schema.ColumnCount(); ++i) {
              padded_targets.emplace_back(left_schema.GetColumn(i).Name().name,
                                          ConstantValueExp(Value()));
            }
            for (size_t i = 0; i < right_schema.ColumnCount(); ++i) {
              const ColumnName column = right_schema.GetColumn(i).Name();
              padded_targets.emplace_back(column.name, ColumnValueExp(column));
            }
            const std::string predicate_key =
                expression.predicate ? (*expression.predicate)->ToString()
                                     : std::string("<null>");
            std::string child_key;
            AppendInteger(child_key, left_id);
            child_key.push_back(':');
            AppendInteger(child_key, right_id);
            // The decomposition's target list decides the produced schema;
            // without it two FULL OUTER JOINs with identical children/ON but
            // different projections would share one derived group and leak
            // each other's schema.
            const std::string schema_key =
                ":" + predicate_key + ":" +
                TargetListFingerprint(expression.target_list);
            const std::vector<std::string> cur_relations =
                memo.Get(group).relations;
            const GroupId left_outer_group = memo.EnsureDerivedGroup(
                cur_relations, "full_to_left_outer:" + child_key + schema_key);
            const GroupId anti_join_group = memo.EnsureDerivedGroup(
                cur_relations, "full_to_anti_join:" + child_key + schema_key);
            const GroupId padded_group = memo.EnsureDerivedGroup(
                cur_relations, "full_to_padded_anti:" + child_key + schema_key);
            if (left_outer_group == group || anti_join_group == group ||
                padded_group == group) {
              return;
            }
            memo.AddExpression(
                left_outer_group,
                LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {left_id, right_id},
                                  .predicate = expression.predicate,
                                  .target_list = expression.target_list,
                                  .join_type = 0,
                                  .output_schema = full_schema});

            memo.AddExpression(
                anti_join_group,
                LogicalExpression{.operation = LogicalOperator::kAntiJoin,
                                  .children = {right_id, left_id},
                                  .predicate = expression.predicate,
                                  .output_schema = right_schema});

            memo.AddExpression(
                padded_group,
                LogicalExpression{.operation = LogicalOperator::kProjection,
                                  .children = {anti_join_group},
                                  .target_list = std::move(padded_targets),
                                  .output_schema = full_schema});

            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kUnionAll,
                                  .children = {left_outer_group, padded_group},
                                  .target_list = expression.target_list,
                                  .output_schema = full_schema});
          }
        },
        LogicalOperator::kOuterJoin));

    // outer_to_inner_join_on_null_rejecting_filter: When Selection over
    // OuterJoin has null-rejecting predicates on the outer-generated nullable
    // relations, rewrite to InnerJoin with the same join condition.
    // Lean proof: lean/TinylambOpt/BagRel.lean (outer_to_inner_join_sound,
    //   coalesce_filter_breaks_outer_to_inner) &
    //   lean/TinylambOpt/NullRejectionAndGroupRewrites.lean
    //   (repairedIsStrict_sound, repairedRejectsAndNeverFalse_sound,
    //   cpp_empty_in_isFalse_bug)
    built.Add(Rule(
        "outer_to_inner_join_on_null_rejecting_filter", Selection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSelection ||
              expression.children.size() != 1 || !expression.predicate ||
              !*expression.predicate) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const Group& input_group = memo.Get(input_id);
          for (const LogicalExpression& join_expr : input_group.expressions) {
            if (join_expr.operation != LogicalOperator::kOuterJoin ||
                join_expr.children.size() != 2) {
              continue;
            }
            const GroupId left_id = join_expr.children[0];
            const GroupId right_id = join_expr.children[1];
            const auto& left_rels = memo.Get(left_id).relations;
            const auto& right_rels = memo.Get(right_id).relations;

            bool can_convert = false;
            if (join_expr.join_type == 0) {  // LeftOuter
              can_convert = ExpressionRejectsNullsOnRelations(
                  *expression.predicate, right_rels);
            } else if (join_expr.join_type == 1) {  // RightOuter
              can_convert = ExpressionRejectsNullsOnRelations(
                  *expression.predicate, left_rels);
            } else if (join_expr.join_type == 2) {  // FullOuter
              can_convert = ExpressionRejectsNullsOnRelations(
                                *expression.predicate, left_rels) &&
                            ExpressionRejectsNullsOnRelations(
                                *expression.predicate, right_rels);
            }
            if (!can_convert) {
              continue;
            }

            const GroupId inner_group = memo.EnsureDerivedGroup(
                memo.Get(input_id).relations,
                "outer_to_inner:" + GroupIdsTag({left_id, right_id}) +
                    PredicateTag(join_expr.predicate));
            if (inner_group == group || inner_group == input_id) {
              continue;
            }
            memo.AddExpression(
                inner_group,
                LogicalExpression{.operation = LogicalOperator::kJoin,
                                  .children = {left_id, right_id},
                                  .predicate = join_expr.predicate,
                                  .target_list = join_expr.target_list,
                                  .output_schema = join_expr.output_schema});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {inner_group},
                                  .predicate = expression.predicate,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kSelection));

    // outer_join_associativity: (A LEFT JOIN B ON p1) LEFT JOIN C ON p2 ->
    // A LEFT JOIN (B LEFT JOIN C ON p2) ON p1 when p2 rejects nulls on B.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (outer_join_assoc_when_p2_rejects_null_sound,
    //    outer_join_assoc_fails_without_null_reject_bug)
    built.Add(Rule(
        "outer_join_associativity", OuterJoin(Any("input"), Any("c")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kOuterJoin ||
              expression.children.size() != 2 || expression.join_type != 0 ||
              !expression.predicate || !*expression.predicate) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const GroupId c_id = bindings.at("c");
          const Group& input_group = memo.Get(input_id);
          for (const LogicalExpression& inner_oj : input_group.expressions) {
            if (inner_oj.operation != LogicalOperator::kOuterJoin ||
                inner_oj.children.size() != 2 || inner_oj.join_type != 0) {
              continue;
            }
            const GroupId a_id = inner_oj.children[0];
            const GroupId b_id = inner_oj.children[1];
            const auto& b_rels = memo.Get(b_id).relations;
            const auto& c_rels = memo.Get(c_id).relations;

            bool touches_only_bc = true;
            for (const auto& col : (*expression.predicate)->TouchedColumns()) {
              if (std::ranges::find(b_rels, col.schema) == b_rels.end() &&
                  std::ranges::find(c_rels, col.schema) == c_rels.end()) {
                touches_only_bc = false;
                break;
              }
            }
            if (!touches_only_bc) {
              continue;
            }
            if (!ExpressionRejectsNullsOnRelations(*expression.predicate,
                                                   b_rels)) {
              continue;
            }

            const GroupId bc_group = memo.EnsureDerivedGroup(
                UnionRelations(b_rels, c_rels),
                "oj_assoc_bc:" + GroupIdsTag({b_id, c_id}) +
                    PredicateTag(expression.predicate));
            if (bc_group == group || bc_group == b_id || bc_group == c_id) {
              continue;
            }
            InheritBranchLocal(memo, bc_group, group);
            memo.AddExpression(
                bc_group,
                LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {b_id, c_id},
                                  .predicate = expression.predicate,
                                  .join_type = 0});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kOuterJoin,
                                  .children = {a_id, bc_group},
                                  .predicate = inner_oj.predicate,
                                  .target_list = expression.target_list,
                                  .join_type = 0,
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kOuterJoin));

    // semi_join_inner_join_reorder: (R SEMI JOIN S ON p1) JOIN T ON p2 ->
    // (R JOIN T ON p2) SEMI JOIN S ON p1.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (semi_join_reorder_and_pushdown_sound)
    built.Add(Rule(
        "semi_join_inner_join_reorder", Join(Any("semi_child"), Any("t")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kJoin ||
              expression.children.size() != 2) {
            return;
          }
          const GroupId semi_child_id = bindings.at("semi_child");
          const GroupId t_id = bindings.at("t");
          const Group& semi_child_group = memo.Get(semi_child_id);
          for (const LogicalExpression& semi_expr :
               semi_child_group.expressions) {
            if (semi_expr.operation != LogicalOperator::kSemiJoin ||
                semi_expr.children.size() != 2 ||
                (semi_expr.predicate && *semi_expr.predicate &&
                 !SafeToReduceEvaluationCount(*semi_expr.predicate))) {
              continue;
            }
            const GroupId r_id = semi_expr.children[0];
            const GroupId s_id = semi_expr.children[1];
            const auto& r_rels = memo.Get(r_id).relations;
            const auto& t_rels = memo.Get(t_id).relations;

            if (expression.predicate && *expression.predicate) {
              bool touches_only_rt = true;
              for (const auto& col :
                   (*expression.predicate)->TouchedColumns()) {
                if (std::ranges::find(r_rels, col.schema) == r_rels.end() &&
                    std::ranges::find(t_rels, col.schema) == t_rels.end()) {
                  touches_only_rt = false;
                  break;
                }
              }
              if (!touches_only_rt) {
                continue;
              }
            }

            const GroupId rt_group = memo.EnsureDerivedGroup(
                UnionRelations(r_rels, t_rels),
                "semi_inner_reorder_rt:" + GroupIdsTag({r_id, t_id}) +
                    PredicateTag(expression.predicate));
            if (rt_group == group || rt_group == r_id || rt_group == t_id) {
              continue;
            }
            InheritBranchLocal(memo, rt_group, group);
            memo.AddExpression(
                rt_group, LogicalExpression{.operation = LogicalOperator::kJoin,
                                            .children = {r_id, t_id},
                                            .predicate = expression.predicate});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                  .children = {rt_group, s_id},
                                  .predicate = semi_expr.predicate,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kJoin));

    // semi_join_commutativity: (R SEMI JOIN S ON p1) SEMI JOIN T ON p2 ->
    // (R SEMI JOIN T ON p2) SEMI JOIN S ON p1.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (semi_join_reorder_and_pushdown_sound)
    built.Add(Rule(
        "semi_join_commutativity", SemiJoin(Any("inner_semi"), Any("t")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSemiJoin ||
              expression.children.size() != 2) {
            return;
          }
          const GroupId inner_semi_id = bindings.at("inner_semi");
          const GroupId t_id = bindings.at("t");
          const Group& inner_semi_group = memo.Get(inner_semi_id);
          for (const LogicalExpression& semi_expr :
               inner_semi_group.expressions) {
            if (semi_expr.operation != LogicalOperator::kSemiJoin ||
                semi_expr.children.size() != 2) {
              continue;
            }
            const GroupId r_id = semi_expr.children[0];
            const GroupId s_id = semi_expr.children[1];
            const auto& r_rels = memo.Get(r_id).relations;
            const auto& t_rels = memo.Get(t_id).relations;

            if (expression.predicate && *expression.predicate) {
              bool touches_only_rt = true;
              for (const auto& col :
                   (*expression.predicate)->TouchedColumns()) {
                if (std::ranges::find(r_rels, col.schema) == r_rels.end() &&
                    std::ranges::find(t_rels, col.schema) == t_rels.end()) {
                  touches_only_rt = false;
                  break;
                }
              }
              if (!touches_only_rt) {
                continue;
              }
            }

            const GroupId rt_group = memo.EnsureDerivedGroup(
                UnionRelations(r_rels, t_rels),
                "semi_comm_rt:" + GroupIdsTag({r_id, t_id}) +
                    PredicateTag(expression.predicate));
            if (rt_group == group || rt_group == r_id || rt_group == t_id) {
              continue;
            }
            InheritBranchLocal(memo, rt_group, group);
            memo.AddExpression(
                rt_group,
                LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                  .children = {r_id, t_id},
                                  .predicate = expression.predicate});
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                  .children = {rt_group, s_id},
                                  .predicate = semi_expr.predicate,
                                  .target_list = expression.target_list,
                                  .output_schema = expression.output_schema});
          }
        },
        LogicalOperator::kSemiJoin));

    // push_down_limit_through_join is DISABLED (see the disabled-rules table
    // in docs/cascades_optimizer.md). Even a uniqueness proof on the right
    // join keys only bounds the match count at one; it does not prove every
    // left row finds a match, so LIMIT pushed into the left side truncates the
    // join's own output whenever an unmatched left row sits inside the limit
    // prefix. That uniqueness proof is now a gate of the separate, ENABLED
    // topn_push_through_proven_one_to_one_join rule below, not of this rule.

    // push_selection_through_window: Push Selection conjuncts that reference
    // only PARTITION BY columns below the Window operator.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (repaired_push_selection_through_window_sound,
    //    cpp_window_pushdown_mixed_partition_bug)
    built.Add(Rule(
        "push_selection_through_window", Selection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSelection ||
              expression.children.size() != 1 || !expression.predicate ||
              !*expression.predicate) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const Group& input_group = memo.Get(input_id);
          for (const LogicalExpression& win_expr : input_group.expressions) {
            if (win_expr.operation != LogicalOperator::kWindow ||
                win_expr.children.size() != 1 ||
                win_expr.partition_by.empty()) {
              continue;
            }
            std::vector<ColumnName> partition_cols;
            partition_cols.reserve(win_expr.partition_by.size());
            for (const auto& p : win_expr.partition_by) {
              if (p && p->Type() == TypeTag::kColumnValue) {
                partition_cols.push_back(p->AsColumnValue().GetColumnName());
              }
            }
            // Every WindowFunctionCallExpression anywhere inside `target_list`
            // (including compound targets such as `ROW_NUMBER() OVER (...) +
            // 1`) must also partition by any column we push on; node-level
            // `partition_by` alone is insufficient on mixed-spec kWindow nodes.
            bool all_calls_valid = true;
            auto check_calls = [&](auto& self,  // NOLINT(misc-no-recursion)
                                   const Expression& expr) -> void {
              if (!all_calls_valid || !expr) {
                return;
              }
              if (expr->Type() == TypeTag::kWindowFunctionExp) {
                const auto& call = expr->AsWindowFunctionCallExpression();
                std::vector<ColumnName> call_cols;
                call_cols.reserve(call.partition_by.size());
                for (const Expression& kp : call.partition_by) {
                  if (kp && kp->Type() == TypeTag::kColumnValue) {
                    call_cols.push_back(kp->AsColumnValue().GetColumnName());
                  }
                }
                std::erase_if(partition_cols, [&](const ColumnName& cand) {
                  return !std::ranges::any_of(
                      call_cols, [&](const ColumnName& cc) {
                        return SameColumnReference(cand, cc);
                      });
                });
                return;
              }
              for (const Expression& child : ExpressionChildren(expr)) {
                self(self, child);
              }
            };
            for (const NamedExpression& target : win_expr.target_list) {
              if (!target.expression) {
                all_calls_valid = false;
                break;
              }
              check_calls(check_calls, target.expression);
              if (!all_calls_valid) {
                break;
              }
            }
            if (!all_calls_valid || partition_cols.empty()) {
              continue;
            }

            std::unordered_set<std::string> window_outputs_lower;
            for (const NamedExpression& target : win_expr.target_list) {
              window_outputs_lower.insert(AsciiToLower(target.name));
            }

            const auto push_conjuncts = SplitConjuncts(*expression.predicate);
            std::vector<Expression> pushable;
            std::vector<Expression> remaining;
            pushable.reserve(push_conjuncts.size());
            remaining.reserve(push_conjuncts.size());
            for (const auto& conjunct : push_conjuncts) {
              if (!conjunct) {
                continue;
              }
              bool can_push = SafeToReduceEvaluationCount(conjunct);
              auto touched = conjunct->TouchedColumns();
              if (touched.empty()) {
                can_push = false;
              }
              for (const auto& col : touched) {
                const bool in_partition = std::ranges::any_of(
                    partition_cols, [&](const ColumnName& partition) {
                      return SameColumnReference(col, partition);
                    });
                if (window_outputs_lower.contains(AsciiToLower(col.name)) ||
                    !in_partition) {
                  can_push = false;
                  break;
                }
              }
              if (can_push) {
                pushable.push_back(conjunct);
              } else {
                remaining.push_back(conjunct);
              }
            }
            if (pushable.empty()) {
              continue;
            }

            const GroupId win_child = win_expr.children[0];
            const Expression combined = CombineConjuncts(pushable);
            const GroupId win_child_filtered = memo.EnsureDerivedGroup(
                memo.Get(win_child).relations,
                "win_part_push:" + GroupIdsTag({win_child}) +
                    combined->ToString());
            if (win_child_filtered == win_child ||
                win_child_filtered == group) {
              continue;
            }
            InheritBranchLocal(memo, win_child_filtered, group);
            memo.AddExpression(
                win_child_filtered,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {win_child},
                                  .predicate = combined});

            if (remaining.empty()) {
              LogicalExpression new_win = win_expr;
              new_win.children = {win_child_filtered};
              memo.AddExpression(group, std::move(new_win));
            } else {
              const GroupId new_win_group = memo.EnsureDerivedGroup(
                  memo.Get(input_id).relations,
                  "win_pushed:" + GroupIdsTag({win_child_filtered}) +
                      TargetListFingerprint(win_expr.target_list));
              if (new_win_group == group || new_win_group == input_id) {
                continue;
              }
              LogicalExpression new_win = win_expr;
              new_win.children = {win_child_filtered};
              memo.AddExpression(new_win_group, std::move(new_win));

              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kSelection,
                                    .children = {new_win_group},
                                    .predicate = CombineConjuncts(remaining)});
            }
          }
        },
        LogicalOperator::kSelection));

    // infer_filter_from_equivalence_class: Given an equality condition between
    // tables (an equivalence class {T1.c, T2.d}) and a filter on T1.c (e.g.
    // T1.c OP Const), infer T2.d OP Const and push it into the selection group.
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (eq_transitivity_and_redundancy_sound)
    built.Add(Rule(
        "infer_filter_from_equivalence_class", Selection(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSelection ||
              expression.children.size() != 1 || !expression.predicate ||
              !*expression.predicate) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const auto& eq_classes =
              memo.Get(input_id).logical_properties.equivalence_classes;
          if (eq_classes.empty()) {
            return;
          }

          std::vector<Expression> existing_conjuncts =
              SplitConjuncts(*expression.predicate);
          std::vector<Expression> new_inferred;

          // The recorded classes are pairs reported by individual join
          // expressions; union-find merges them so a filter can infer across
          // an a=b, b=c chain and not only direct pairs. Every member of a
          // merged class is equal on every row the inner joins emit, so
          // substituting the filter column by any member keeps the selection
          // semantically unchanged (NULL rows never satisfy a join equality).
          size_t member_count = 0;
          for (const auto& ec : eq_classes) {
            member_count += ec.size();
          }
          std::unordered_map<std::string, size_t> member_node;
          std::vector<size_t> class_parent;
          member_node.reserve(member_count);
          class_parent.reserve(member_count);
          const auto find_root = [&class_parent](size_t node) {
            while (class_parent[node] != node) {
              class_parent[node] = class_parent[class_parent[node]];
              node = class_parent[node];
            }
            return node;
          };
          const auto node_for = [&](const std::string& member) {
            const auto [it, inserted] =
                member_node.emplace(member, class_parent.size());
            if (inserted) {
              class_parent.push_back(class_parent.size());
            }
            return it->second;
          };
          for (const auto& ec : eq_classes) {
            if (ec.size() < 2) {
              continue;
            }
            auto member = ec.begin();
            const size_t first = node_for(*member);
            for (++member; member != ec.end(); ++member) {
              const size_t left = find_root(first);
              const size_t right = find_root(node_for(*member));
              if (left != right) {
                class_parent[left] = right;
              }
            }
          }

          std::unordered_set<std::string> known_texts;
          for (const auto& existing : existing_conjuncts) {
            if (existing) {
              known_texts.insert(existing->ToString());
            }
          }
          std::unordered_set<std::string> inferred_texts;
          const auto emit_for_class = [&](const ColumnName& col_name,
                                          const auto& make_expr) {
            const std::string col_str = col_name.ToString();
            const auto found = member_node.find(col_str);
            if (found == member_node.end()) {
              return;
            }
            const size_t root = find_root(found->second);
            for (const auto& [member, node] : member_node) {
              if (member == col_str || find_root(node) != root) {
                continue;
              }
              Expression inferred = make_expr(ColumnName(member));
              std::string text = inferred->ToString();
              if (known_texts.insert(text).second &&
                  inferred_texts.insert(std::move(text)).second) {
                new_inferred.push_back(std::move(inferred));
              }
            }
          };
          for (const auto& conjunct : existing_conjuncts) {
            if (!conjunct) {
              continue;
            }
            if (conjunct->Type() == TypeTag::kInExp) {
              const auto& in = conjunct->AsInExpression();
              if (in.child_ && in.child_->Type() == TypeTag::kColumnValue &&
                  !in.list_.empty() &&
                  std::ranges::all_of(in.list_, [](const Expression& item) {
                    return item && item->Type() == TypeTag::kConstantValue;
                  })) {
                emit_for_class(in.child_->AsColumnValue().GetColumnName(),
                               [&](const ColumnName& member) {
                                 return InExpressionExp(ColumnValueExp(member),
                                                        in.list_);
                               });
              }
              continue;
            }
            if (conjunct->Type() == TypeTag::kUnaryExp) {
              const auto& unary = conjunct->AsUnaryExpression();
              if (unary.Op() == UnaryOperation::kIsNotNull && unary.Child() &&
                  unary.Child()->Type() == TypeTag::kColumnValue) {
                emit_for_class(unary.Child()->AsColumnValue().GetColumnName(),
                               [](const ColumnName& member) {
                                 return UnaryExpressionExp(
                                     ColumnValueExp(member),
                                     UnaryOperation::kIsNotNull);
                               });
              }
              continue;
            }
            if (conjunct->Type() != TypeTag::kBinaryExp) {
              continue;
            }
            const auto& bin = conjunct->AsBinaryExpression();
            const auto op = bin.Op();
            if (!bin.Left() || !bin.Right()) {
              continue;
            }
            if (op == BinaryOperation::kLike) {
              if (bin.Left()->Type() == TypeTag::kColumnValue &&
                  bin.Right()->Type() == TypeTag::kConstantValue) {
                const Value& pattern =
                    bin.Right()->AsConstantValue().GetValue();
                if (!pattern.IsNull() && pattern.type == ValueType::kVarChar) {
                  emit_for_class(bin.Left()->AsColumnValue().GetColumnName(),
                                 [&](const ColumnName& member) {
                                   return BinaryExpressionExp(
                                       ColumnValueExp(member),
                                       BinaryOperation::kLike, bin.Right());
                                 });
                }
              }
              continue;
            }
            if (op != BinaryOperation::kEquals &&
                op != BinaryOperation::kNotEquals &&
                op != BinaryOperation::kGreaterThan &&
                op != BinaryOperation::kGreaterThanEquals &&
                op != BinaryOperation::kLessThan &&
                op != BinaryOperation::kLessThanEquals) {
              continue;
            }
            const Expression* col_expr = nullptr;
            const Expression* const_expr = nullptr;
            bool col_on_left = true;
            if (bin.Left()->Type() == TypeTag::kColumnValue &&
                bin.Right()->Type() == TypeTag::kConstantValue) {
              col_expr = &bin.Left();
              const_expr = &bin.Right();
            } else if (bin.Right()->Type() == TypeTag::kColumnValue &&
                       bin.Left()->Type() == TypeTag::kConstantValue) {
              col_expr = &bin.Right();
              const_expr = &bin.Left();
              col_on_left = false;
            }
            if (!col_expr || !const_expr) {
              continue;
            }
            emit_for_class(
                (*col_expr)->AsColumnValue().GetColumnName(),
                [&](const ColumnName& member) {
                  return col_on_left
                             ? BinaryExpressionExp(ColumnValueExp(member), op,
                                                   *const_expr)
                             : BinaryExpressionExp(*const_expr, op,
                                                   ColumnValueExp(member));
                });
          }

          if (!new_inferred.empty()) {
            std::vector<Expression> combined = existing_conjuncts;
            combined.reserve(existing_conjuncts.size() + new_inferred.size());
            for (const auto& inf : new_inferred) {
              combined.push_back(inf);
            }
            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kSelection,
                                  .children = {input_id},
                                  .predicate = CombineConjuncts(combined)});
          }
        },
        LogicalOperator::kSelection));

    // push_semi_join_through_inner_join: (A JOIN B ON p_ab) SEMI JOIN C ON
    // p_semi -> (A SEMI JOIN C ON p_semi) JOIN B ON p_ab (if p_semi touches
    // only A and C) or A JOIN (B SEMI JOIN C ON p_semi) ON p_ab (if p_semi
    // touches only B and C).
    // Lean proof: lean/TinylambOpt/SetJoinAndScalarRewrites.lean
    //   (semi_join_reorder_and_pushdown_sound)
    built.Add(Rule(
        "push_semi_join_through_inner_join",
        SemiJoin(Any("inner_join"), Any("c")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kSemiJoin ||
              expression.children.size() != 2 || !expression.predicate ||
              !*expression.predicate ||
              !SafeToReduceEvaluationCount(*expression.predicate)) {
            return;
          }
          const GroupId inner_join_id = bindings.at("inner_join");
          const GroupId c_id = bindings.at("c");
          const std::vector<std::string> c_rels = memo.Get(c_id).relations;
          const std::vector<LogicalExpression> join_expressions =
              memo.Get(inner_join_id).expressions;

          for (const LogicalExpression& join_expr : join_expressions) {
            if (join_expr.operation != LogicalOperator::kJoin ||
                join_expr.children.size() != 2) {
              continue;
            }
            const GroupId a_id = join_expr.children[0];
            const GroupId b_id = join_expr.children[1];
            const std::vector<std::string> a_rels = memo.Get(a_id).relations;
            const std::vector<std::string> b_rels = memo.Get(b_id).relations;

            bool touches_b = false;
            bool touches_a = false;
            bool touches_only_valid = true;
            for (const auto& col : (*expression.predicate)->TouchedColumns()) {
              bool in_a = std::ranges::find(a_rels, col.schema) != a_rels.end();
              bool in_b = std::ranges::find(b_rels, col.schema) != b_rels.end();
              bool in_c = std::ranges::find(c_rels, col.schema) != c_rels.end();
              if (in_a) {
                touches_a = true;
              }
              if (in_b) {
                touches_b = true;
              }
              if (!in_a && !in_b && !in_c) {
                touches_only_valid = false;
                break;
              }
            }
            if (!touches_only_valid) {
              continue;
            }

            const auto& group_rels = memo.Get(group).relations;
            const auto rels_disjoint = [](const std::vector<std::string>& lhs,
                                          const std::vector<std::string>& rhs) {
              return std::ranges::none_of(lhs, [&](const std::string& l) {
                return std::ranges::find(rhs, l) != rhs.end();
              });
            };
            if (touches_a && !touches_b) {
              const std::vector<std::string> ac_rels =
                  UnionRelations(a_rels, c_rels);
              if (!rels_disjoint(ac_rels, b_rels) ||
                  UnionRelations(ac_rels, b_rels) != group_rels) {
                continue;
              }
              const GroupId ac_group = memo.EnsureDerivedGroup(
                  ac_rels, "semi_inner_push_ac:" + GroupIdsTag({a_id, c_id}) +
                               PredicateTag(expression.predicate));
              if (ac_group == group || ac_group == a_id || ac_group == c_id) {
                continue;
              }
              InheritBranchLocal(memo, ac_group, group);
              memo.AddExpression(
                  ac_group,
                  LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                    .children = {a_id, c_id},
                                    .predicate = expression.predicate});
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {ac_group, b_id},
                                    .predicate = join_expr.predicate,
                                    .target_list = expression.target_list,
                                    .output_schema = expression.output_schema});
            } else if (touches_b && !touches_a) {
              const std::vector<std::string> bc_rels =
                  UnionRelations(b_rels, c_rels);
              if (!rels_disjoint(a_rels, bc_rels) ||
                  UnionRelations(a_rels, bc_rels) != group_rels) {
                continue;
              }
              const GroupId bc_group = memo.EnsureDerivedGroup(
                  bc_rels, "semi_inner_push_bc:" + GroupIdsTag({b_id, c_id}) +
                               PredicateTag(expression.predicate));
              if (bc_group == group || bc_group == b_id || bc_group == c_id) {
                continue;
              }
              InheritBranchLocal(memo, bc_group, group);
              memo.AddExpression(
                  bc_group,
                  LogicalExpression{.operation = LogicalOperator::kSemiJoin,
                                    .children = {b_id, c_id},
                                    .predicate = expression.predicate});
              memo.AddExpression(
                  group,
                  LogicalExpression{.operation = LogicalOperator::kJoin,
                                    .children = {a_id, bc_group},
                                    .predicate = join_expr.predicate,
                                    .target_list = expression.target_list,
                                    .output_schema = expression.output_schema});
            }
          }
        },
        LogicalOperator::kSemiJoin));

    // push_limit_through_left_join: Limit over LeftOuterJoin where right join
    // keys form a candidate key on the right side.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (push_limit_through_left_join_sound)
    built.Add(Rule(
        "push_limit_through_left_join", Limit(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kLimit ||
              expression.children.size() != 1) {
            return;
          }
          // D5: this equivalence is only sound for an unordered LIMIT -- any
          // subset of the join output is acceptable then. An ordered LIMIT
          // (or WITH TIES, which needs the order to define peers) must keep
          // its position above the join so the restored order picks the same
          // rows; the rewrite below drops every ordering field.
          if (expression.with_ties || !expression.sort_ascending.empty() ||
              !expression.sort_nulls_first.empty() ||
              !expression.target_list.empty()) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const Group& input_group = memo.Get(input_id);
          if (expression.limit_offset >
              std::numeric_limits<size_t>::max() - expression.limit_count) {
            return;
          }
          const size_t total_limit =
              expression.limit_count + expression.limit_offset;
          if (total_limit == 0) {
            return;
          }

          for (const LogicalExpression& ojoin : input_group.expressions) {
            if (ojoin.operation != LogicalOperator::kOuterJoin ||
                ojoin.join_type != 0 || ojoin.children.size() != 2 ||
                !ojoin.predicate.has_value() || !*ojoin.predicate ||
                !SafeToReduceEvaluationCount(*ojoin.predicate) ||
                !ExpressionCannotThrowForPlanner(*ojoin.predicate)) {
              continue;
            }
            const GroupId left_id = ojoin.children[0];
            const GroupId right_id = ojoin.children[1];

            bool left_already_limited = false;
            for (const auto& lexpr : memo.Get(left_id).expressions) {
              if (lexpr.operation == LogicalOperator::kLimit &&
                  lexpr.limit_count <= total_limit) {
                left_already_limited = true;
                break;
              }
            }
            if (left_already_limited) {
              continue;
            }

            std::unordered_set<std::string> right_join_cols;
            const auto& right_rels = memo.Get(right_id).relations;
            const std::vector<Expression> conjuncts =
                SplitConjuncts(*ojoin.predicate);
            right_join_cols.reserve(conjuncts.size() * 2);
            for (const auto& conjunct : conjuncts) {
              if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
                continue;
              }
              const auto& bin = conjunct->AsBinaryExpression();
              if (bin.Op() != BinaryOperation::kEquals) {
                continue;
              }
              if (bin.Left()->Type() == TypeTag::kColumnValue) {
                const auto& col = bin.Left()->AsColumnValue().GetColumnName();
                if (std::ranges::find(right_rels, col.schema) !=
                    right_rels.end()) {
                  InsertColumnMatcherNames(right_join_cols, col);
                }
              }
              if (bin.Right()->Type() == TypeTag::kColumnValue) {
                const auto& col = bin.Right()->AsColumnValue().GetColumnName();
                if (std::ranges::find(right_rels, col.schema) !=
                    right_rels.end()) {
                  InsertColumnMatcherNames(right_join_cols, col);
                }
              }
            }
            if (right_join_cols.empty() ||
                !memo.Get(right_id).logical_properties.IsUniqueOn(
                    right_join_cols) ||
                memo.Get(left_id).relations.size() != 1 ||
                memo.Get(right_id).relations.size() != 1 ||
                !memo.IsProvenOneToOne(memo.Get(left_id).relations.front(),
                                       memo.Get(right_id).relations.front())) {
              continue;
            }
            bool exact_key_conjunction = true;
            for (const Expression& conjunct : conjuncts) {
              if (!conjunct || conjunct->Type() != TypeTag::kBinaryExp) {
                exact_key_conjunction = false;
                break;
              }
              const auto& binary = conjunct->AsBinaryExpression();
              if (binary.Op() != BinaryOperation::kEquals ||
                  binary.Left()->Type() != TypeTag::kColumnValue ||
                  binary.Right()->Type() != TypeTag::kColumnValue) {
                exact_key_conjunction = false;
                break;
              }
              const ColumnName& lhs =
                  binary.Left()->AsColumnValue().GetColumnName();
              const ColumnName& rhs =
                  binary.Right()->AsColumnValue().GetColumnName();
              const bool lhs_left =
                  lhs.schema == memo.Get(left_id).relations.front();
              const bool rhs_right =
                  rhs.schema == memo.Get(right_id).relations.front();
              const bool lhs_right =
                  lhs.schema == memo.Get(right_id).relations.front();
              const bool rhs_left =
                  rhs.schema == memo.Get(left_id).relations.front();
              if (!((lhs_left && rhs_right) || (lhs_right && rhs_left))) {
                exact_key_conjunction = false;
                break;
              }
            }
            if (!exact_key_conjunction) {
              continue;
            }

            std::string limit_tag = "ojoin_limit_left:";
            AppendInteger(limit_tag, total_limit);
            limit_tag.push_back(':');
            AppendInteger(limit_tag, left_id);
            limit_tag.push_back(':');
            AppendInteger(limit_tag, right_id);
            limit_tag.push_back(':');
            limit_tag += (*ojoin.predicate)->ToString();
            const GroupId limit_left_group =
                memo.EnsureDerivedGroup(memo.Get(left_id).relations, limit_tag);
            if (limit_left_group == left_id || limit_left_group == group) {
              continue;
            }
            memo.AddExpression(
                limit_left_group,
                LogicalExpression{.operation = LogicalOperator::kLimit,
                                  .children = {left_id},
                                  .limit_count = total_limit,
                                  .limit_offset = 0});

            std::string ojoin_tag = "ojoin_limited_left:";
            AppendInteger(ojoin_tag, total_limit);
            ojoin_tag += ':';
            AppendInteger(ojoin_tag, left_id);
            ojoin_tag += ':';
            AppendInteger(ojoin_tag, right_id);
            ojoin_tag += ':';
            ojoin_tag += (*ojoin.predicate)->ToString();
            const GroupId new_ojoin_group = memo.EnsureDerivedGroup(
                memo.Get(input_id).relations, ojoin_tag);
            if (new_ojoin_group == group || new_ojoin_group == input_id) {
              continue;
            }
            LogicalExpression new_ojoin = ojoin;
            new_ojoin.children = {limit_left_group, right_id};
            memo.AddExpression(new_ojoin_group, std::move(new_ojoin));

            memo.AddExpression(
                group,
                LogicalExpression{.operation = LogicalOperator::kLimit,
                                  .children = {new_ojoin_group},
                                  .limit_count = expression.limit_count,
                                  .limit_offset = expression.limit_offset});
          }
        },
        LogicalOperator::kLimit));

    // window_halo_topn: TopN over unpartitioned bounded-ROWS Window sharing the
    // exact ORDER BY spec can restrict the Window input to the sorted halo
    // `[offset - max_preceding, offset + limit + max_following)` via an inner
    // TopN and slice off only `[offset - halo_lo, ...)` above the Window.
    // Lean proof: lean/TinylambOpt/WindowHalo.lean (window_halo_sound)
    built.Add(Rule(
        "window_halo_topn", TopN(Window(Any(), "window")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const char* disable_halo =
              ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_WINDOW_HALO");
          if (disable_halo != nullptr && disable_halo[0] != '\0' &&
              disable_halo[0] != '0') {
            return;
          }
          if (expression.operation != LogicalOperator::kTopN ||
              expression.children.size() != 1 || expression.with_ties ||
              expression.limit_count == 0 ||
              expression.prior_limit_offset != 0 ||
              expression.target_list.empty() ||
              expression.target_list.size() !=
                  expression.sort_ascending.size()) {
            return;
          }
          size_t end_excl = 0;
          if (__builtin_add_overflow(expression.limit_offset,
                                     expression.limit_count, &end_excl)) {
            return;
          }
          const GroupId window_group_id = bindings.at("window");
          if (window_group_id == group ||
              memo.Get(window_group_id)
                  .tag.starts_with("window-halo-window:") ||
              memo.Get(window_group_id)
                  .tag.starts_with("window-prefix-window:")) {
            return;
          }
          const std::vector<LogicalExpression> window_exprs =
              memo.Get(window_group_id).expressions;
          const std::vector<NamedExpression> topn_targets =
              expression.target_list;
          const std::vector<bool> topn_ascending = expression.sort_ascending;
          const std::vector<std::optional<bool>> topn_nulls_first =
              expression.sort_nulls_first;
          const size_t topn_limit = expression.limit_count;
          const size_t topn_offset = expression.limit_offset;
          const Schema topn_schema = expression.output_schema;
          for (const LogicalExpression& win : window_exprs) {
            if (win.operation != LogicalOperator::kWindow ||
                win.children.size() != 1 || !win.partition_by.empty() ||
                win.target_list.empty()) {
              continue;
            }
            const GroupId input_id = win.children[0];
            if (input_id == group || input_id == window_group_id ||
                memo.Get(input_id).tag.starts_with("window-halo-topn:") ||
                ReachableChildHasWindow(memo, input_id)) {
              continue;
            }
            const std::vector<std::string> relations =
                memo.Get(input_id).relations;
            auto columns_match = [&](const ColumnName& a, const ColumnName& b) {
              if (SameColumnReference(a, b)) {
                return true;
              }
              if (relations.size() == 1 &&
                  (a.schema.empty() || b.schema.empty())) {
                const std::string& rel = relations.front();
                const bool a_ok =
                    a.schema.empty() || IdentifierEquals(a.schema, rel);
                const bool b_ok =
                    b.schema.empty() || IdentifierEquals(b.schema, rel);
                return a_ok && b_ok && IdentifierEquals(a.name, b.name);
              }
              return false;
            };
            auto is_supported_halo_agg = [](std::string_view fn) {
              return IdentifierEquals(fn, "SUM") ||
                     IdentifierEquals(fn, "COUNT") ||
                     IdentifierEquals(fn, "AVG") ||
                     IdentifierEquals(fn, "MIN") || IdentifierEquals(fn, "MAX");
            };
            size_t max_preceding = 0;
            size_t max_following = 0;
            auto parse_bound = [&](const WindowFrameBound& bound) -> bool {
              if (bound.type == WindowFrameBoundType::kCurrentRow) {
                return true;
              }
              if (bound.type != WindowFrameBoundType::kOffsetPreceding &&
                  bound.type != WindowFrameBoundType::kOffsetFollowing) {
                return false;
              }
              if (!bound.offset ||
                  bound.offset->Type() != TypeTag::kConstantValue ||
                  dynamic_cast<const ParameterSlot*>(bound.offset.get()) !=
                      nullptr) {
                return false;
              }
              const Value& val = bound.offset->AsConstantValue().GetValue();
              if (val.IsNull() || val.type != ValueType::kInt64 ||
                  val.IsUnsigned() || val.value.int_value < 0) {
                return false;
              }
              const auto off = static_cast<size_t>(val.value.int_value);
              if (bound.type == WindowFrameBoundType::kOffsetPreceding) {
                max_preceding = std::max(max_preceding, off);
              } else {
                max_following = std::max(max_following, off);
              }
              return true;
            };

            bool ok = true;
            for (const NamedExpression& target : win.target_list) {
              if (!target.expression ||
                  target.expression->Type() != TypeTag::kWindowFunctionExp) {
                ok = false;
                break;
              }
              const auto& call =
                  target.expression->AsWindowFunctionCallExpression();
              if (!call.partition_by.empty() || !call.has_frame ||
                  call.frame_unit != WindowFrameUnit::kRows ||
                  call.exclusion != WindowFrameExclusion::kNone ||
                  call.where_filter || !call.inner_order_by.empty() ||
                  call.inner_limit.has_value() ||
                  !is_supported_halo_agg(call.function)) {
                ok = false;
                break;
              }
              for (const Expression& arg : call.args) {
                if (!arg || !SafePlannerExpression(memo, arg)) {
                  ok = false;
                  break;
                }
              }
              if (!ok || !parse_bound(call.frame_start) ||
                  !parse_bound(call.frame_end)) {
                ok = false;
                break;
              }
              if (call.order_by.size() != topn_targets.size()) {
                ok = false;
                break;
              }
              for (size_t j = 0; j < call.order_by.size(); ++j) {
                const WindowOrderTerm& wt = call.order_by[j];
                const Expression& topn_key = topn_targets[j].expression;
                if (!wt.expression || !topn_key) {
                  ok = false;
                  break;
                }
                const bool expr_eq =
                    (wt.expression->Type() == TypeTag::kColumnValue &&
                     topn_key->Type() == TypeTag::kColumnValue)
                        ? columns_match(
                              wt.expression->AsColumnValue().GetColumnName(),
                              topn_key->AsColumnValue().GetColumnName())
                        : (wt.expression->ToString() == topn_key->ToString());
                const std::optional<bool> topn_nulls =
                    j < topn_nulls_first.size() ? topn_nulls_first[j]
                                                : std::nullopt;
                if (!expr_eq || wt.ascending != topn_ascending[j] ||
                    wt.nulls_first.value_or(wt.ascending) !=
                        topn_nulls.value_or(wt.ascending) ||
                    CollationOfExpression(wt.expression) !=
                        CollationOfExpression(topn_key)) {
                  ok = false;
                  break;
                }
              }
              if (!ok) {
                break;
              }
            }
            if (!ok) {
              continue;
            }
            const size_t halo_lo =
                topn_offset > max_preceding ? topn_offset - max_preceding : 0;
            size_t halo_hi = 0;
            if (__builtin_add_overflow(end_excl, max_following, &halo_hi)) {
              continue;
            }
            const size_t halo_count = halo_hi - halo_lo;
            if (halo_count == 0) {
              continue;
            }
            const size_t outer_offset = topn_offset - halo_lo;

            std::string sig = GroupIdsTag({input_id}) + "|" +
                              WindowNodeIdentity(win) + "|" + win.Fingerprint();
            AppendInteger(sig, halo_lo);
            sig.push_back(':');
            AppendInteger(sig, halo_count);
            sig.push_back('|');
            for (size_t j = 0; j < topn_targets.size(); ++j) {
              const std::string text = topn_targets[j].expression->ToString();
              AppendInteger(sig, text.size());
              sig.push_back(':');
              sig.append(text);
              sig.push_back(topn_ascending[j] ? '+' : '-');
              const std::optional<bool> nf = j < topn_nulls_first.size()
                                                 ? topn_nulls_first[j]
                                                 : std::nullopt;
              sig.push_back(nf ? (*nf ? '1' : '0') : '?');
            }

            const GroupId halo_topn_group =
                memo.EnsureDerivedGroup(relations, "window-halo-topn:" + sig);
            if (halo_topn_group == group ||
                halo_topn_group == window_group_id ||
                halo_topn_group == input_id) {
              continue;
            }
            memo.AddExpression(
                halo_topn_group,
                LogicalExpression{.operation = LogicalOperator::kTopN,
                                  .children = {input_id},
                                  .target_list = topn_targets,
                                  .sort_ascending = topn_ascending,
                                  .sort_nulls_first = topn_nulls_first,
                                  .limit_count = halo_count,
                                  .limit_offset = halo_lo,
                                  .with_ties = false});

            const GroupId halo_win_group =
                memo.EnsureDerivedGroup(relations, "window-halo-window:" + sig);
            if (halo_win_group == group || halo_win_group == window_group_id ||
                halo_win_group == input_id ||
                halo_win_group == halo_topn_group) {
              continue;
            }
            LogicalExpression new_win = win;
            new_win.children = {halo_topn_group};
            memo.AddExpression(halo_win_group, std::move(new_win));

            memo.AddExpression(
                group, LogicalExpression{.operation = LogicalOperator::kTopN,
                                         .children = {halo_win_group},
                                         .target_list = topn_targets,
                                         .sort_ascending = topn_ascending,
                                         .sort_nulls_first = topn_nulls_first,
                                         .limit_count = topn_limit,
                                         .limit_offset = outer_offset,
                                         .prior_limit_offset = halo_lo,
                                         .with_ties = false,
                                         .output_schema = topn_schema});
          }
        },
        LogicalOperator::kTopN));

    // push_topn_with_ties_through_left_join: TopN ordered strictly on left
    // columns over LeftOuterJoin can push `TopN(offset + limit WITH TIES)`
    // into the preserved left branch because every left row emits >= 1 output
    // row in LEFT JOIN and ties keep all peers of the boundary key.
    // Lean proof: lean/TinylambOpt/OuterFetchTies.lean
    //   (sql_outer_fetch_ties_sound)
    built.Add(Rule(
        "push_topn_with_ties_through_left_join", TopN(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          const char* disable_ties =
              ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_OUTER_FETCH_TIES");
          if (disable_ties != nullptr && disable_ties[0] != '\0' &&
              disable_ties[0] != '0') {
            return;
          }
          if (expression.operation != LogicalOperator::kTopN ||
              expression.children.size() != 1 || expression.limit_count == 0 ||
              expression.prior_limit_offset != 0 ||
              expression.target_list.empty() ||
              expression.target_list.size() !=
                  expression.sort_ascending.size()) {
            return;
          }
          size_t total_limit = 0;
          if (__builtin_add_overflow(expression.limit_count,
                                     expression.limit_offset, &total_limit) ||
              total_limit == 0) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          if (input_id == group ||
              memo.Get(input_id).tag.starts_with("ojoin_topn_ties_join:")) {
            return;
          }
          auto is_pure_join_side_expr = [](auto&& self,
                                           const Expression& expr) -> bool {
            if (!expr) {
              return false;
            }
            switch (expr->Type()) {
              case TypeTag::kColumnValue:
                return true;
              case TypeTag::kConstantValue:
                return dynamic_cast<const ParameterSlot*>(expr.get()) ==
                       nullptr;
              case TypeTag::kBinaryExp: {
                const auto& b = expr->AsBinaryExpression();
                switch (b.Op()) {
                  case BinaryOperation::kEquals:
                  case BinaryOperation::kNotEquals:
                  case BinaryOperation::kLessThan:
                  case BinaryOperation::kLessThanEquals:
                  case BinaryOperation::kGreaterThan:
                  case BinaryOperation::kGreaterThanEquals:
                  case BinaryOperation::kIsDistinctFrom:
                  case BinaryOperation::kIsNotDistinctFrom:
                  case BinaryOperation::kAnd:
                  case BinaryOperation::kOr:
                  case BinaryOperation::kXor:
                    return self(self, b.Left()) && self(self, b.Right());
                  default:
                    return false;
                }
              }
              case TypeTag::kUnaryExp: {
                const auto& u = expr->AsUnaryExpression();
                return u.Op() != UnaryOperation::kMinus &&
                       self(self, u.Child());
              }
              case TypeTag::kInExp:
              case TypeTag::kCaseExp: {
                const auto children = ExpressionChildren(expr);
                return !children.empty() &&
                       std::ranges::all_of(children, [&](const Expression& ch) {
                         return self(self, ch);
                       });
              }
              default:
                return false;
            }
          };

          const LogicalExpression& outer_template = expression;
          const std::vector<LogicalExpression> input_exprs =
              memo.Get(input_id).expressions;
          const std::vector<std::string> join_rels =
              memo.Get(input_id).relations;
          for (const LogicalExpression& ojoin : input_exprs) {
            if (ojoin.operation != LogicalOperator::kOuterJoin ||
                ojoin.join_type != 0 || ojoin.children.size() != 2 ||
                !ojoin.predicate.has_value() || !*ojoin.predicate ||
                !is_pure_join_side_expr(is_pure_join_side_expr,
                                        *ojoin.predicate)) {
              continue;
            }
            const GroupId left_id = ojoin.children[0];
            const GroupId right_id = ojoin.children[1];
            if (memo.Get(left_id).tag.starts_with("ojoin_topn_ties_left:")) {
              continue;
            }
            bool left_already_bounded = false;
            for (const LogicalExpression& lexpr :
                 memo.Get(left_id).expressions) {
              if ((lexpr.operation == LogicalOperator::kTopN &&
                   lexpr.with_ties && lexpr.limit_offset == 0 &&
                   lexpr.limit_count <= total_limit) ||
                  (lexpr.operation == LogicalOperator::kLimit &&
                   lexpr.limit_offset == 0 &&
                   lexpr.limit_count <= total_limit)) {
                left_already_bounded = true;
                break;
              }
            }
            if (left_already_bounded) {
              continue;
            }

            const std::vector<std::string> left_rels =
                memo.Get(left_id).relations;
            const std::vector<std::string> right_rels =
                memo.Get(right_id).relations;
            auto rel_contains = [](const std::vector<std::string>& rels,
                                   const std::string& schema) {
              return std::ranges::any_of(rels, [&](const std::string& rel) {
                return IdentifierEquals(rel, schema);
              });
            };
            bool all_left_only = true;
            bool touched_any = false;
            for (const NamedExpression& key : outer_template.target_list) {
              if (!key.expression ||
                  !is_pure_join_side_expr(is_pure_join_side_expr,
                                          key.expression)) {
                all_left_only = false;
                break;
              }
              const auto touched = key.expression->TouchedColumns();
              for (const ColumnName& col : touched) {
                touched_any = true;
                if (col.schema.empty() ||
                    !rel_contains(left_rels, col.schema) ||
                    rel_contains(right_rels, col.schema)) {
                  all_left_only = false;
                  break;
                }
              }
              if (!all_left_only) {
                break;
              }
            }
            if (!all_left_only || !touched_any) {
              continue;
            }

            std::string sig;
            AppendInteger(sig, total_limit);
            sig.push_back(':');
            AppendInteger(sig, left_id);
            sig.push_back(':');
            AppendInteger(sig, right_id);
            sig.push_back(':');
            const std::string pred_str = (*ojoin.predicate)->ToString();
            AppendInteger(sig, pred_str.size());
            sig.push_back('/');
            sig.append(pred_str);
            sig.push_back('|');
            for (size_t j = 0; j < outer_template.target_list.size(); ++j) {
              const std::string key_str =
                  outer_template.target_list[j].expression->ToString();
              AppendInteger(sig, key_str.size());
              sig.push_back(':');
              sig.append(key_str);
              sig.push_back(outer_template.sort_ascending[j] ? '+' : '-');
              const std::optional<bool> nf =
                  j < outer_template.sort_nulls_first.size()
                      ? outer_template.sort_nulls_first[j]
                      : std::nullopt;
              sig.push_back(nf ? (*nf ? '1' : '0') : '?');
            }

            const GroupId topn_left_group = memo.EnsureDerivedGroup(
                left_rels, "ojoin_topn_ties_left:" + sig);
            if (topn_left_group == left_id || topn_left_group == group ||
                topn_left_group == input_id) {
              continue;
            }
            memo.AddExpression(
                topn_left_group,
                LogicalExpression{
                    .operation = LogicalOperator::kTopN,
                    .children = {left_id},
                    .target_list = outer_template.target_list,
                    .sort_ascending = outer_template.sort_ascending,
                    .sort_nulls_first = outer_template.sort_nulls_first,
                    .limit_count = total_limit,
                    .limit_offset = 0,
                    .with_ties = true});

            const GroupId new_ojoin_group = memo.EnsureDerivedGroup(
                join_rels, "ojoin_topn_ties_join:" + sig);
            if (new_ojoin_group == group || new_ojoin_group == input_id ||
                new_ojoin_group == topn_left_group) {
              continue;
            }
            LogicalExpression new_ojoin = ojoin;
            new_ojoin.children = {topn_left_group, right_id};
            memo.AddExpression(new_ojoin_group, std::move(new_ojoin));

            LogicalExpression outer_topn = outer_template;
            outer_topn.children = {new_ojoin_group};
            memo.AddExpression(group, std::move(outer_topn));
          }
        },
        LogicalOperator::kTopN));

    // merge_adjacent_windows: Fuse Window_1(Window_2(X)) into a single
    // Window(X) when both windows have identical PARTITION BY and Window_1
    // does not reference Window_2's outputs. ORDER BY/frame specifications
    // remain on each target's WindowFunctionCallExpression.
    // Lean proof: lean/TinylambOpt/WindowTopNDecorrelate.lean
    //   (window_stack_and_merge_sound)
    built.Add(Rule(
        "merge_adjacent_windows", Window(Any("input")),
        [](const Bindings& bindings, Memo& memo, GroupId group,
           const LogicalExpression& expression) {
          if (expression.operation != LogicalOperator::kWindow ||
              expression.children.size() != 1) {
            return;
          }
          const GroupId input_id = bindings.at("input");
          const Group& input_group = memo.Get(input_id);

          for (const LogicalExpression& inner_win : input_group.expressions) {
            if (inner_win.operation != LogicalOperator::kWindow ||
                inner_win.children.size() != 1 ||
                inner_win.children[0] == group) {
              continue;
            }
            if (expression.partition_by.size() !=
                inner_win.partition_by.size()) {
              continue;
            }
            bool part_match = true;
            for (size_t i = 0; i < expression.partition_by.size(); ++i) {
              const std::string lhs =
                  expression.partition_by[i]
                      ? expression.partition_by[i]->ToString()
                      : std::string("<null>");
              const std::string rhs =
                  inner_win.partition_by[i]
                      ? inner_win.partition_by[i]->ToString()
                      : std::string("<null>");
              if (lhs != rhs) {
                part_match = false;
                break;
              }
            }
            if (!part_match) {
              continue;
            }

            // Normal window lowering leaves these node-level sort flags
            // empty; keep a conservative guard for explicitly supplied IR.
            if (expression.sort_ascending != inner_win.sort_ascending ||
                expression.sort_nulls_first != inner_win.sort_nulls_first) {
              continue;
            }

            std::unordered_set<std::string> inner_outputs;
            for (const auto& target : inner_win.target_list) {
              inner_outputs.insert(target.name);
            }
            bool touches_inner_output = false;
            for (const auto& target : expression.target_list) {
              if (!target.expression) {
                continue;
              }
              for (const auto& col : target.expression->TouchedColumns()) {
                if (inner_outputs.contains(col.name)) {
                  touches_inner_output = true;
                  break;
                }
              }
              if (touches_inner_output) {
                break;
              }
            }
            if (touches_inner_output) {
              continue;
            }

            std::vector<NamedExpression> merged_targets = inner_win.target_list;
            merged_targets.reserve(inner_win.target_list.size() +
                                   expression.target_list.size());
            for (const auto& target : expression.target_list) {
              merged_targets.push_back(target);
            }

            LogicalExpression merged_win = expression;
            merged_win.children = inner_win.children;
            merged_win.target_list = std::move(merged_targets);
            memo.AddExpression(group, std::move(merged_win));
          }
        },
        LogicalOperator::kWindow));

    rule_detail::RegisterPredicateAndJoinRules(built);
    rule_detail::RegisterAggregateAndDistinctRules(built);
    return built;
  }();
  return rules;
}

}  // namespace tinylamb::cascades
