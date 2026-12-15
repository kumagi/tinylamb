/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_GOOGLESQL_AST_VISITOR_INTERNAL_HPP
#define TINYLAMB_GOOGLESQL_AST_VISITOR_INTERNAL_HPP

#include <algorithm>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "expression/expression.hpp"
#include "expression/window_function_expression.hpp"
#include "query/googlesql_ast.hpp"
#include "query/statement.hpp"

namespace tinylamb::ast_visitor_detail {

// Canonical string-literal decoding (quote stripping, '' / \n / \uXXXX
// unescaping and multi-component concatenation).
StatusOr<std::string> DecodeString(const GoogleSqlAstNode& node);

inline Status AstStatus(std::string message) {
  return StatusError(StatusCode::kInvalidArgument, std::move(message));
}
inline Status AstErr(std::string_view message) {
  return AstStatus("GoogleSQL AST: " + std::string(message));
}
inline std::string Lower(std::string_view value) { return AsciiToLower(value); }
inline std::string UpperCopy(std::string_view text) {
  return AsciiToUpper(text);
}
[[nodiscard]] inline bool Contains(std::string_view s,
                                   std::string_view needle) {
  return s.find(needle) != std::string_view::npos;
}
[[nodiscard]] inline bool In(std::string_view key,
                             std::initializer_list<std::string_view> list) {
  return std::ranges::find(list, key) != list.end();
}
[[nodiscard]] inline bool HasDetail(const GoogleSqlAstNode& node,
                                    std::string_view needle) {
  return Contains(node.detail, needle);
}
[[nodiscard]] inline const GoogleSqlAstNode* FirstChildExcept(
    const GoogleSqlAstNode& node,
    std::initializer_list<std::string_view> skip) {
  for (const auto& child : node.children) {
    if (!In(child->kind, skip)) {
      return child.get();
    }
  }
  return nullptr;
}

class ScopedDepthGuard {
 public:
  ScopedDepthGuard(size_t& counter, size_t limit) noexcept
      : counter_(counter), failed_(counter >= limit) {
    if (!failed_) {
      ++counter_;
    }
  }
  ~ScopedDepthGuard() {
    if (!failed_) {
      --counter_;
    }
  }
  ScopedDepthGuard(const ScopedDepthGuard&) = delete;
  ScopedDepthGuard& operator=(const ScopedDepthGuard&) = delete;
  ScopedDepthGuard(ScopedDepthGuard&&) = delete;
  ScopedDepthGuard& operator=(ScopedDepthGuard&&) = delete;
  [[nodiscard]] bool failed() const noexcept { return failed_; }

 private:
  size_t& counter_;
  bool failed_;
};

StatusOr<std::vector<std::string>> CollectIdentifiers(
    const GoogleSqlAstNode& list);
bool ContainsNonImmutableCall(const Expression& expr);

// UDF types and registries
struct SqlUdf {
  std::string name;
  std::vector<std::pair<std::string, bool>>
      parameters;  // (lower name, NOT AGGREGATE)
  std::vector<std::shared_ptr<GoogleSqlAstNode>> default_values;
  bool is_aggregate{false};
  std::shared_ptr<GoogleSqlAstNode> root;  // owns the AST copy
  const GoogleSqlAstNode* body{nullptr};
  std::string table_function_source;
  // Body analysis: how often each parameter occurs, and whether the body is
  // too complex (subqueries, aggregates) for argument-once binding.
  std::vector<size_t> parameter_counts;
  bool simple_body{true};
  // Connection that created the definition (see SetUdfSessionScope). 0 is the
  // unscoped CLI/test harness.
  uint64_t owner_session{0};
};

// Session-scoped UDF registry (0 = unscoped thread-local CLI/test default).
void SetUdfSessionScope(uint64_t session_id);
uint64_t UdfSessionScope();
void RegisterUdf(SqlUdf udf);
SqlUdf* FindUdf(const std::string& name);
// Issue 2553: first session-local UDF/TVF or unshadowed TEMP view/table ref,
// so persistent CREATE VIEW rejects un-cataloged session-local dependencies.
std::optional<std::string> FirstSessionLocalUdfReference(
    const GoogleSqlAstNode& node);
std::optional<std::string> FirstSessionTempViewReference(
    const GoogleSqlAstNode& node);
std::optional<std::string> FirstSessionTempTableReference(
    const GoogleSqlAstNode& node, uint64_t db_instance_id);
bool AstReferencesTable(const GoogleSqlAstNode& node,
                        std::string_view lowered_table);
void PurgeUdfSessionDefinitions(uint64_t session_id);
bool HasUdfDefinitionsForCurrentScope();

std::unordered_map<std::string, Expression>& SessionConstantExpressions();
// Read-only lookup; returns nullptr without inserting an empty outer-map entry.
const std::unordered_map<std::string, Expression>*
FindSessionConstantExpressions();
void ClearSessionConstantExpressionsForScope(uint64_t session_id);

struct UdfExpansionFrame {
  const SqlUdf* udf;
  const std::vector<Expression>* arguments;
  size_t mask_depth;
};

extern thread_local std::vector<UdfExpansionFrame> t_udf_frames;
extern thread_local std::vector<std::unordered_set<std::string>>
    t_udf_bound_masks;

// Named windows
struct NamedWindowParts {
  std::vector<Expression> partition_by;
  std::vector<WindowOrderTerm> order_by;
  WindowFrameUnit frame_unit{WindowFrameUnit::kDefault};
  WindowFrameBound frame_start;
  WindowFrameBound frame_end;
  bool has_frame{false};
  WindowFrameExclusion exclusion{WindowFrameExclusion::kNone};
};

extern thread_local std::unordered_map<std::string, NamedWindowParts>
    t_named_windows;
StatusOr<NamedWindowParts> ParseWindowSpecification(
    const GoogleSqlAstNode& spec);
void CollectFromBoundNames(const GoogleSqlAstNode& node,
                           std::unordered_set<std::string>* names);

extern thread_local const std::string* t_visit_source;
void SkipSqlTrivia(std::string_view text, size_t* position);
inline bool IsLateralIdentifierChar(char c) {
  return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
         (c >= '0' && c <= '9') || c == '_';
}
inline bool IsAstTrivia(std::string_view kind) { return kind == "Location"; }
inline bool IsTriviaOrHint(std::string_view kind) {
  return kind == "Location" || kind == "Hint";
}

std::string SliceSource(const GoogleSqlAstNode* node);

StatusOr<int64_t> ParseIntLiteral(const GoogleSqlAstNode& node);
StatusOr<uint64_t> ParseUnsignedLiteral(const GoogleSqlAstNode& node);
StatusOr<std::string> DecodeSingleComponent(std::string_view value);

StatusOr<std::string> SqlTypeFromAst(const GoogleSqlAstNode& node);
StatusOr<std::string> Identifier(const GoogleSqlAstNode& node);
StatusOr<std::vector<std::string>> PathParts(const GoogleSqlAstNode& path);
StatusOr<std::string> Path(const GoogleSqlAstNode& path);
StatusOr<std::string> Alias(const GoogleSqlAstNode& node);
StatusOr<Expression> BuildNewConstructor(const GoogleSqlAstNode& node);

// Ordering terms
StatusOr<WindowOrderTerm> ParseOrderingTerm(const GoogleSqlAstNode* term);
StatusOr<std::vector<WindowOrderTerm>> ParseOrderingList(
    const GoogleSqlAstNode* list);

// Struct helpers
std::optional<std::vector<std::string>> StructProjectionFields(
    const Expression& expression, size_t depth = 0);

// Core visitors
StatusOr<Expression> VisitExpression(const GoogleSqlAstNode& node);
StatusOr<std::shared_ptr<SelectStatement>> VisitQuery(
    const GoogleSqlAstNode& query);

inline StatusOr<const GoogleSqlAstNode*> ReqChild(const GoogleSqlAstNode& n,
                                                  std::string_view kind,
                                                  std::string_view err) {
  const GoogleSqlAstNode* c = n.Child(kind);
  return c != nullptr ? StatusOr<const GoogleSqlAstNode*>(c)
                      : AstStatus(std::string(err));
}
inline StatusOr<std::string> ReqPath(const GoogleSqlAstNode& n,
                                     std::string_view err) {
  ASSIGN_OR_RETURN(const GoogleSqlAstNode*, p,
                   ReqChild(n, "PathExpression", err));
  return Path(*p);
}
inline StatusOr<std::string> ReqIdent(const GoogleSqlAstNode& n,
                                      std::string_view err) {
  ASSIGN_OR_RETURN(const GoogleSqlAstNode*, id, ReqChild(n, "Identifier", err));
  return Identifier(*id);
}
template <typename T, typename Dst>
inline Status SetFrom(StatusOr<T> r, Dst* out) {
  if (!r.HasValue()) {
    return r.GetStatus();
  }
  *out = r.MoveValue();
  return Status::kSuccess;
}
template <typename T>
inline Status PushFrom(StatusOr<T> r, std::vector<T>* out) {
  if (!r.HasValue()) {
    return r.GetStatus();
  }
  out->push_back(r.MoveValue());
  return Status::kSuccess;
}
inline Status VisitInto(const GoogleSqlAstNode& n, Expression* out) {
  return SetFrom(VisitExpression(n), out);
}

struct GroupingSetBranchContext {
  const std::unordered_set<std::string_view>& all_key_texts;
  std::unordered_set<std::string_view> active_key_texts;
};

// Branch contexts borrow these fingerprints for one synchronous expansion.
class
    GroupingSetKeyTexts {  // NOLINT(cppcoreguidelines-special-member-functions):
                           // scope-owned cleanup.

 public:
  explicit GroupingSetKeyTexts(
      const std::vector<std::vector<Expression>>& grouping_sets);

  [[nodiscard]] GroupingSetBranchContext ForBranch(
      const std::vector<Expression>& active) const;
  [[nodiscard]] const std::string& TextOf(const Expression& key) const {
    return by_expression_.at(key.get());
  }

 private:
  std::unordered_map<const ExpressionBase*, std::string> by_expression_;
  std::unordered_set<std::string_view> all_;
};

bool ContainsAggregate(const Expression& expression);
bool ContainsGroupingCall(const Expression& expression);
StatusOr<Expression> RewriteGroupingSetBranch(
    const Expression& e, const GroupingSetBranchContext& ctx);
StatusOr<std::shared_ptr<SelectStatement>> ExpandGroupingSets(
    std::shared_ptr<SelectStatement> stmt,
    const std::vector<std::vector<Expression>>& sets);
StatusOr<SelectSource> ExpandPivotSource(SelectSource base,
                                         const GoogleSqlAstNode& pivot);
StatusOr<SelectSource> ExpandUnpivotSource(const SelectSource& base,
                                           const GoogleSqlAstNode& unpivot);

StatusOr<std::unique_ptr<Statement>> VisitCreate(const GoogleSqlAstNode& root);
StatusOr<std::unique_ptr<Statement>> VisitInsert(const GoogleSqlAstNode& root);
StatusOr<std::unique_ptr<Statement>> VisitUpdate(const GoogleSqlAstNode& root);
StatusOr<std::unique_ptr<Statement>> VisitDelete(const GoogleSqlAstNode& root);
StatusOr<std::unique_ptr<Statement>> VisitAlterTable(
    const GoogleSqlAstNode& root);
StatusOr<std::unique_ptr<Statement>> VisitMerge(const GoogleSqlAstNode& root);

}  // namespace tinylamb::ast_visitor_detail

#endif  // TINYLAMB_GOOGLESQL_AST_VISITOR_INTERNAL_HPP
