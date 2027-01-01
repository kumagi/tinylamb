/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_STATEMENT_HPP
#define TINYLAMB_EXPRESSION_STATEMENT_HPP

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/set_operation.hpp"
#include "common/status_or.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/table_sample_spec.hpp"
#include "expression/window_function_expression.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class SelectStatement;
struct SetOperationTree;
inline void AppendSetOperationTreeFingerprint(std::ostringstream& stream,
                                              const SetOperationTree* tree,
                                              const SelectStatement* self);

namespace stmt_detail {

template <typename Range, typename Fn>
inline void DumpJoin(std::ostream& o, const Range& r, Fn&& fn,
                     const char* sep = ", ") {
  bool first = true;
  for (const auto& item : r) {
    if (!first) {
      o << sep;
    }
    first = false;
    fn(item);
  }
}

template <typename Range>
inline void DumpJoin(std::ostream& o, const Range& r, const char* sep = ", ") {
  DumpJoin(o, r, [&](const auto& item) { o << item; }, sep);
}

inline void DumpExpr(std::ostream& o, const Expression& e,
                     const char* empty = "<null>") {
  if (e) {
    o << *e;
  } else {
    o << empty;
  }
}

inline void DumpBracketed(std::ostream& o, const char* label, const auto& r,
                          auto&& fn) {
  o << label << '[';
  DumpJoin(o, r, fn);
  o << ']';
}

inline void AppendNulls(std::ostringstream& s, bool asc,
                        const std::optional<bool>& nf) {
  s << asc << ':' << (nf.has_value() ? (*nf ? '1' : '0') : 'n') << ';';
}

inline void DumpOptionalSample(const std::optional<TableSampleSpec>& sample,
                               std::ostream& o) {
  if (sample.has_value()) {
    sample->Dump(o);
  }
}

}  // namespace stmt_detail

struct RecursiveDepthSpec {
  std::string column{"depth"};
  int64_t lower{0};
  int64_t upper{0};
  // Bounds written as integer literals are consumed by the template binder.
  bool lower_is_literal{false};
  bool upper_is_literal{false};
};

struct SetOperationMatch {
  bool corresponding{false};
  bool by_name{false};
  std::vector<std::string> columns;
};

enum class JoinType : uint8_t { kCross, kInner, kLeft, kRight, kFull };

struct VectorSearchSpec {
  std::string table, column;
  Expression query, top_k, ef_search;
  std::string index_name;
};

struct SelectSource {
  SelectSource() = default;
  SelectSource(std::string in_table, std::string in_alias,
               std::shared_ptr<SelectStatement> in_query = nullptr,
               JoinType in_join_type = JoinType::kCross,
               Expression in_join_condition = nullptr,
               Expression in_unnest = nullptr)
      : table(std::move(in_table)),
        alias(std::move(in_alias)),
        query(std::move(in_query)),
        join_type(in_join_type),
        join_condition(std::move(in_join_condition)),
        unnest(std::move(in_unnest)) {}

  std::string table, alias;
  std::shared_ptr<SelectStatement> query;
  JoinType join_type{JoinType::kCross};
  Expression join_condition, unnest;
  std::string offset_alias;
  bool is_lateral{false};
  bool from_nested_join{false};
  std::vector<SelectSource> nested_sources;
  std::vector<std::string> using_columns;
  std::string using_alias;
  std::optional<TableSampleSpec> sample;
  std::optional<VectorSearchSpec> vector_search;
};

// No kExplain: EXPLAIN [ANALYZE] is a Prepare-level string prefix.
enum class StatementType : uint8_t {
  kCreateTable,
  kDropTable,
  kSelect,
  kInsert,
  kUpdate,
  kDelete,
  kMerge,
  kAnalyze,
  kAlterTable,
  kCreateMaterializedView,
  kDropMaterializedView,
  kRefreshMaterializedView,
  kCreateView,
  kDropView,
  kCreateIndex,
  kDropIndex,
  kCreateFunction,
  kCreateConstant,
};

struct UniqueConstraintDef {
  std::string name;
  std::vector<std::string> columns;
};

struct AlterTableAction {
  enum class Kind : uint8_t { kRenameTo, kRenameColumn, kAddColumn };
  Kind kind{Kind::kRenameTo};
  std::string new_name, old_column;
  bool if_exists{false};
  bool if_not_exists{false};
  std::optional<Column> added_column;
};

inline std::string StatementTypeName(StatementType t) {
  static constexpr std::array<const char*, 18> kNames = {
      "CreateTable",
      "DropTable",
      "Select",
      "Insert",
      "Update",
      "Delete",
      "Merge",
      "Analyze",
      "AlterTable",
      "CreateMaterializedView",
      "DropMaterializedView",
      "RefreshMaterializedView",
      "CreateView",
      "DropView",
      "CreateIndex",
      "DropIndex",
      "CreateFunction",
      "CreateConstant",
  };
  static_assert(kNames.size() ==
                static_cast<size_t>(StatementType::kCreateConstant) + 1);
  const auto idx = static_cast<size_t>(t);
  return idx < kNames.size() ? kNames[idx] : "Unknown";
}

// Value-copied by view/UDF expansion clones.
// NOLINTNEXTLINE(cppcoreguidelines-special-member-functions)
class Statement {
 public:
  explicit Statement(StatementType type) : type_(type) {}
  virtual ~Statement() = default;
  [[nodiscard]] StatementType Type() const { return type_; }
  virtual void Dump(std::ostream& o) const = 0;
  friend std::ostream& operator<<(std::ostream& o, const Statement& s) {
    o << StatementTypeName(s.Type()) << ' ';
    s.Dump(o);
    return o;
  }

 private:
  StatementType type_;
};

struct ForeignKeyDef {
  enum class Action : uint8_t { kNoAction = 0 };
  std::string name;
  std::vector<std::string> child_columns;
  std::string parent_table;
  std::vector<std::string> parent_columns;
  Action on_delete{Action::kNoAction};
  Action on_update{Action::kNoAction};
  bool enforced{true};
};

struct CheckConstraintDef {
  std::string name;
  std::string expr_sql;
  Expression expr;
  bool enforced{true};
};

class AlterTableStatement : public Statement {
 public:
  AlterTableStatement(std::string table_name, AlterTableAction action)
      : Statement(StatementType::kAlterTable),
        table_name_(std::move(table_name)),
        action_(std::move(action)) {}
  [[nodiscard]] const std::string& TableName() const { return table_name_; }
  [[nodiscard]] const AlterTableAction& Action() const { return action_; }
  void Dump(std::ostream& o) const override {
    if (action_.kind == AlterTableAction::Kind::kAddColumn) {
      o << "table=" << table_name_ << " action=add-column ";
      if (action_.added_column.has_value()) {
        o << *action_.added_column;
      }
      return;
    }
    const bool col = action_.kind == AlterTableAction::Kind::kRenameColumn;
    o << "table=" << table_name_
      << " action=" << (col ? "rename-column " : "rename-to ");
    if (col && !action_.old_column.empty()) {
      o << action_.old_column << " to ";
    }
    o << action_.new_name;
  }

 private:
  std::string table_name_;
  AlterTableAction action_;
};

class CreateIndexStatement : public Statement {
 public:
  CreateIndexStatement(std::string name, std::string table,
                       std::vector<std::string> keys,
                       std::vector<std::string> storing, bool unique,
                       bool if_not_exists, bool search = false,
                       bool vector = false)
      : Statement(StatementType::kCreateIndex),
        name_(std::move(name)),
        table_(std::move(table)),
        keys_(std::move(keys)),
        storing_(std::move(storing)),
        unique_(unique),
        if_not_exists_(if_not_exists),
        search_(search),
        vector_(vector) {}
  [[nodiscard]] const std::string& Name() const { return name_; }
  [[nodiscard]] const std::string& TableName() const { return table_; }
  [[nodiscard]] const std::vector<std::string>& Keys() const { return keys_; }
  [[nodiscard]] const std::vector<std::string>& Storing() const {
    return storing_;
  }
  [[nodiscard]] bool Unique() const { return unique_; }
  [[nodiscard]] bool IfNotExists() const { return if_not_exists_; }
  [[nodiscard]] bool Search() const { return search_; }
  [[nodiscard]] bool Vector() const { return vector_; }
  void SetVector(bool vector) { vector_ = vector; }
  void Dump(std::ostream& o) const override {
    o << "name=" << name_ << " table=" << table_ << " unique=" << unique_
      << (search_ ? " search=true" : "") << (vector_ ? " vector=true" : "")
      << (if_not_exists_ ? " if_not_exists=true" : "") << " keys=[";
    stmt_detail::DumpJoin(o, keys_);
    o << "] storing=[";
    stmt_detail::DumpJoin(o, storing_);
    o << ']';
  }

 private:
  std::string name_, table_;
  std::vector<std::string> keys_, storing_;
  bool unique_, if_not_exists_;
  bool search_{false};
  bool vector_{false};
};

class DropIndexStatement : public Statement {
 public:
  DropIndexStatement(std::string index_name, bool if_exists = false,
                     std::string table_name = {})
      : Statement(StatementType::kDropIndex),
        index_name_(std::move(index_name)),
        table_name_(std::move(table_name)),
        if_exists_(if_exists) {}
  [[nodiscard]] const std::string& IndexName() const { return index_name_; }
  [[nodiscard]] const std::string& TableName() const { return table_name_; }
  [[nodiscard]] bool IfExists() const { return if_exists_; }
  void Dump(std::ostream& o) const override {
    o << "index=" << index_name_;
    if (!table_name_.empty()) {
      o << " table=" << table_name_;
    }
    o << (if_exists_ ? " if_exists" : "");
  }

 private:
  std::string index_name_, table_name_;
  bool if_exists_{false};
};

class CreateTableStatement : public Statement {
 public:
  CreateTableStatement(std::string table_name, std::vector<Column> columns,
                       bool if_not_exists = false, bool or_replace = false,
                       bool is_temp = false)
      : CreateTableStatement(std::move(table_name), std::move(columns), {},
                             nullptr, if_not_exists, or_replace, is_temp) {}
  CreateTableStatement(std::string table_name, std::vector<Column> columns,
                       std::vector<ForeignKeyDef> foreign_keys,
                       bool if_not_exists = false, bool or_replace = false,
                       bool is_temp = false)
      : CreateTableStatement(std::move(table_name), std::move(columns),
                             std::move(foreign_keys), nullptr, if_not_exists,
                             or_replace, is_temp) {}
  CreateTableStatement(std::string table_name,
                       std::shared_ptr<SelectStatement> as_query,
                       bool if_not_exists = false, bool or_replace = false,
                       bool is_temp = false)
      : CreateTableStatement(std::move(table_name), {}, {}, std::move(as_query),
                             if_not_exists, or_replace, is_temp) {}
  CreateTableStatement(std::string table_name, std::vector<Column> columns,
                       std::vector<ForeignKeyDef> foreign_keys,
                       std::shared_ptr<SelectStatement> as_query,
                       bool if_not_exists = false, bool or_replace = false,
                       bool is_temp = false)
      : Statement(StatementType::kCreateTable),
        table_name_(std::move(table_name)),
        columns_(std::move(columns)),
        foreign_keys_(std::move(foreign_keys)),
        as_query_(std::move(as_query)),
        if_not_exists_(if_not_exists),
        or_replace_(or_replace),
        is_temp_(is_temp) {}

  [[nodiscard]] const std::string& TableName() const { return table_name_; }
  [[nodiscard]] const std::vector<Column>& Columns() const { return columns_; }
  [[nodiscard]] const std::vector<ForeignKeyDef>& ForeignKeys() const {
    return foreign_keys_;
  }
  [[nodiscard]] const std::shared_ptr<SelectStatement>& AsQuery() const {
    return as_query_;
  }
  [[nodiscard]] bool IsAsSelect() const { return as_query_ != nullptr; }
  [[nodiscard]] bool IfNotExists() const { return if_not_exists_; }
  [[nodiscard]] bool OrReplace() const { return or_replace_; }
  [[nodiscard]] bool IsTemp() const { return is_temp_; }
  void SetEngine(std::string engine) { engine_ = std::move(engine); }
  [[nodiscard]] const std::string& Engine() const { return engine_; }
  void SetPrimaryKeyColumns(std::vector<std::string> cols) {
    primary_key_columns_ = std::move(cols);
  }
  [[nodiscard]] const std::vector<std::string>& PrimaryKeyColumns() const {
    return primary_key_columns_;
  }
  void SetCheckConstraints(std::vector<CheckConstraintDef> checks) {
    check_constraints_ = std::move(checks);
  }
  [[nodiscard]] const std::vector<CheckConstraintDef>& CheckConstraints()
      const {
    return check_constraints_;
  }
  void SetUniqueConstraints(std::vector<UniqueConstraintDef> uniques) {
    unique_constraints_ = std::move(uniques);
  }
  [[nodiscard]] const std::vector<UniqueConstraintDef>& UniqueConstraints()
      const {
    return unique_constraints_;
  }
  void Dump(std::ostream& o) const override {
    o << "table=" << table_name_ << (is_temp_ ? " temp" : "")
      << (if_not_exists_ ? " if_not_exists" : "")
      << (or_replace_ ? " or_replace" : "");
    if (!engine_.empty()) {
      o << " engine=" << engine_;
    }
    if (!columns_.empty()) {
      o << " columns=[";
      stmt_detail::DumpJoin(o, columns_);
      o << ']';
    }
    for (const ForeignKeyDef& fk : foreign_keys_) {
      if (!fk.name.empty()) {
        o << " CONSTRAINT " << fk.name;
      }
      o << " FOREIGN KEY (";
      stmt_detail::DumpJoin(o, fk.child_columns);
      o << ") REFERENCES " << fk.parent_table << '(';
      stmt_detail::DumpJoin(o, fk.parent_columns);
      o << ')';
      if (!fk.enforced) {
        o << " NOT ENFORCED";
      }
    }
    for (const CheckConstraintDef& ck : check_constraints_) {
      if (!ck.name.empty()) {
        o << " CONSTRAINT " << ck.name;
      }
      o << " CHECK (" << ck.expr_sql << ')';
      if (!ck.enforced) {
        o << " NOT ENFORCED";
      }
    }
    for (const UniqueConstraintDef& uc : unique_constraints_) {
      if (!uc.name.empty()) {
        o << " CONSTRAINT " << uc.name;
      }
      o << " UNIQUE (";
      stmt_detail::DumpJoin(o, uc.columns);
      o << ')';
    }
    o << (as_query_ ? " AS SELECT" : "");
  }

 private:
  std::string table_name_;
  std::vector<Column> columns_;
  std::vector<ForeignKeyDef> foreign_keys_;
  std::shared_ptr<SelectStatement> as_query_;
  bool if_not_exists_{false};
  bool or_replace_{false};
  bool is_temp_{false};
  std::string engine_;
  std::vector<std::string> primary_key_columns_;
  std::vector<CheckConstraintDef> check_constraints_;
  std::vector<UniqueConstraintDef> unique_constraints_;
};

class CreateMaterializedViewStatement : public Statement {
 public:
  CreateMaterializedViewStatement(std::string view_name, bool if_not_exists,
                                  std::shared_ptr<SelectStatement> query,
                                  std::string query_text)
      : Statement(StatementType::kCreateMaterializedView),
        view_name_(std::move(view_name)),
        if_not_exists_(if_not_exists),
        query_(std::move(query)),
        query_text_(std::move(query_text)) {}
  [[nodiscard]] const std::string& ViewName() const { return view_name_; }
  [[nodiscard]] bool IfNotExists() const { return if_not_exists_; }
  [[nodiscard]] const std::shared_ptr<SelectStatement>& Query() const {
    return query_;
  }
  [[nodiscard]] const std::string& QueryText() const { return query_text_; }
  void Dump(std::ostream& o) const override {
    o << "view=" << view_name_ << (if_not_exists_ ? " if_not_exists" : "")
      << " AS " << query_text_;
  }

 private:
  std::string view_name_;
  bool if_not_exists_;
  std::shared_ptr<SelectStatement> query_;
  std::string query_text_;
};

class CreateViewStatement : public Statement {
 public:
  CreateViewStatement(std::string view_name, bool or_replace,
                      std::string query_text, bool if_not_exists = false,
                      bool is_temp = false)
      : Statement(StatementType::kCreateView),
        view_name_(std::move(view_name)),
        or_replace_(or_replace),
        query_text_(std::move(query_text)),
        if_not_exists_(if_not_exists),
        is_temp_(is_temp) {}
  [[nodiscard]] const std::string& ViewName() const { return view_name_; }
  [[nodiscard]] bool OrReplace() const { return or_replace_; }
  [[nodiscard]] bool IfNotExists() const { return if_not_exists_; }
  [[nodiscard]] bool IsTemp() const { return is_temp_; }
  [[nodiscard]] const std::string& QueryText() const { return query_text_; }
  void Dump(std::ostream& o) const override {
    o << "view=" << view_name_ << (or_replace_ ? " or_replace" : "")
      << (if_not_exists_ ? " if_not_exists" : "") << (is_temp_ ? " temp" : "")
      << " AS " << query_text_;
  }

 private:
  std::string view_name_;
  bool or_replace_;
  std::string query_text_;
  bool if_not_exists_{false};
  bool is_temp_{false};
};

// Deferred CREATE FUNCTION / CREATE CONSTANT side effect run at execution time.
class CreateObjectStatement : public Statement {
 public:
  CreateObjectStatement(StatementType kind, std::function<Status()> side_effect,
                        std::vector<NamedExpression> result_projection)
      : Statement(kind),
        side_effect_(std::move(side_effect)),
        result_projection_(std::move(result_projection)) {}
  Status RunSideEffect() const {  // NOLINT(modernize-use-nodiscard)
    return side_effect_ ? side_effect_() : Status::kSuccess;
  }
  [[nodiscard]] const std::vector<NamedExpression>& ResultProjection() const {
    return result_projection_;
  }
  void Dump(std::ostream& o) const override {
    o << "create_object=" << StatementTypeName(Type())
      << " has_side_effect=" << static_cast<bool>(side_effect_) << " result=[";
    stmt_detail::DumpJoin(o, result_projection_);
    o << ']';
  }

 private:
  std::function<Status()> side_effect_;
  std::vector<NamedExpression> result_projection_;
};

namespace stmt_detail {
class NamedDropBase : public Statement {
 public:
  NamedDropBase(StatementType kind, std::string name, bool if_exists)
      : Statement(kind), name_(std::move(name)), if_exists_(if_exists) {}
  [[nodiscard]] bool IfExists() const { return if_exists_; }

 protected:
  void DumpNamed(std::ostream& o, const char* label,
                 const char* suffix = "") const {
    o << label << '=' << name_ << (if_exists_ ? " if_exists" : "") << suffix;
  }
  std::string name_;
  bool if_exists_;
};
}  // namespace stmt_detail

class DropViewStatement : public stmt_detail::NamedDropBase {
 public:
  explicit DropViewStatement(std::string view_name, bool if_exists = false)
      : NamedDropBase(StatementType::kDropView, std::move(view_name),
                      if_exists) {}
  [[nodiscard]] const std::string& ViewName() const { return name_; }
  void Dump(std::ostream& o) const override { DumpNamed(o, "view"); }
};

class DropMaterializedViewStatement : public stmt_detail::NamedDropBase {
 public:
  explicit DropMaterializedViewStatement(std::string view_name,
                                         bool if_exists = false)
      : NamedDropBase(StatementType::kDropMaterializedView,
                      std::move(view_name), if_exists) {}
  [[nodiscard]] const std::string& ViewName() const { return name_; }
  void Dump(std::ostream& o) const override {
    DumpNamed(o, "view", " [materialized]");
  }
};

class RefreshMaterializedViewStatement : public Statement {
 public:
  explicit RefreshMaterializedViewStatement(std::string view_name,
                                            bool if_exists = false)
      : Statement(StatementType::kRefreshMaterializedView),
        view_name_(std::move(view_name)),
        if_exists_(if_exists) {}
  [[nodiscard]] const std::string& ViewName() const { return view_name_; }
  [[nodiscard]] bool IfExists() const { return if_exists_; }
  void Dump(std::ostream& o) const override {
    o << "refresh view=" << view_name_ << (if_exists_ ? " if_exists" : "");
  }

 private:
  std::string view_name_;
  bool if_exists_;
};

class DropTableStatement : public stmt_detail::NamedDropBase {
 public:
  explicit DropTableStatement(std::string table_name, bool if_exists = false)
      : NamedDropBase(StatementType::kDropTable, std::move(table_name),
                      if_exists) {}
  [[nodiscard]] const std::string& TableName() const { return name_; }
  void Dump(std::ostream& o) const override { DumpNamed(o, "table"); }
};

class SelectStatement : public Statement {
 public:
  struct OrderByTerm {
    Expression expression;
    bool ascending{true};
    std::optional<bool> nulls_first;
    bool ordinal_resolved{false};
    size_t resolved_ordinal{0};
  };

  SelectStatement() : Statement(StatementType::kSelect) {}
  SelectStatement(std::vector<NamedExpression> select_list,
                  std::vector<std::string> from_clause, Expression where_clause,
                  std::vector<OrderByTerm> order_by = {},
                  std::optional<size_t> limit = std::nullopt, size_t offset = 0,
                  bool distinct = false)
      : Statement(StatementType::kSelect),
        select_list_(std::move(select_list)),
        from_clause_(std::move(from_clause)),
        where_clause_(std::move(where_clause)),
        order_by_(std::move(order_by)),
        limit_(limit.value_or(0)),
        has_limit_(limit.has_value()),
        offset_(offset),
        distinct_(distinct) {
    for (const std::string& table : from_clause_) {
      sources_.emplace_back(table, table, nullptr, JoinType::kCross, nullptr);
    }
  }

  const std::vector<NamedExpression>& SelectList() const {
    return select_list_;
  }
  void SetSelectList(std::vector<NamedExpression> v) {
    Set(select_list_, std::move(v));
  }
  const std::vector<std::string>& FromClause() const { return from_clause_; }
  const Expression& WhereClause() const { return where_clause_; }
  void SetWhereClause(Expression v) { Set(where_clause_, std::move(v)); }
  const std::vector<OrderByTerm>& OrderBy() const { return order_by_; }
  size_t Limit() const { return limit_; }
  bool HasLimit() const { return has_limit_; }
  void SetLimit(std::optional<size_t> limit) {
    has_limit_ = limit.has_value();
    Set(limit_, limit.value_or(0));
  }
  void SetOffset(size_t v) { Set(offset_, v); }
  size_t Offset() const { return offset_; }
  bool Distinct() const { return distinct_; }
  void SetDistinct(bool v) { Set(distinct_, v); }
  bool HasDistinctOn() const { return !distinct_on_.empty(); }
  const std::vector<Expression>& DistinctOn() const { return distinct_on_; }
  void SetDistinctOn(std::vector<Expression> v) {
    distinct_ = true;
    Set(distinct_on_, std::move(v), true);
  }
  bool ForUpdate() const { return for_update_; }
  void SetForUpdate(bool v) { Set(for_update_, v); }
  bool WithTies() const { return with_ties_; }
  void SetWithTies(bool v) { Set(with_ties_, v, v); }
  const std::vector<SelectSource>& Sources() const { return sources_; }
  const std::vector<Expression>& GroupBy() const { return group_by_; }
  const Expression& Having() const { return having_; }
  const std::unordered_map<std::string, std::shared_ptr<SelectStatement>>&
  WithQueries() const {
    return with_queries_;
  }
  bool RequiresRelationalEvaluation() const { return complex_; }
  bool AsStruct() const { return as_struct_; }
  void SetAsStruct(bool v) { Set(as_struct_, v); }
  const std::unordered_map<std::string, std::string>& Aliases() const {
    return aliases_;
  }
  void AddAlias(std::string alias, std::string table) {
    aliases_.insert_or_assign(std::move(alias), std::move(table));
    runtime_id_.Bump();
  }
  void SetSources(std::vector<SelectSource> v) { Set(sources_, std::move(v)); }
  void SetGroupBy(std::vector<Expression> v) {
    group_by_ordinals_.clear();
    Set(group_by_, std::move(v), true);
  }
  void SetGroupByOrdinals(std::vector<size_t> v) {
    Set(group_by_ordinals_, std::move(v));
  }
  [[nodiscard]] const std::vector<size_t>& GroupByOrdinals() const {
    return group_by_ordinals_;
  }
  void SetGroupAll(bool v) { Set(group_all_, v); }
  bool IsGroupAll() const { return group_all_; }
  void SetGroupByAll(bool v) { Set(group_by_all_, v); }
  bool IsGroupByAll() const { return group_by_all_; }
  void SetGroupingSets(std::vector<Expression> keys,
                       std::vector<std::vector<size_t>> sets) {
    grouping_set_keys_ = std::move(keys);
    grouping_sets_ = std::move(sets);
    MarkComplex();
  }
  void ClearGroupingSets() {
    grouping_set_keys_.clear();
    grouping_sets_.clear();
    runtime_id_.Bump();
  }
  [[nodiscard]] const std::vector<Expression>& GroupingSetKeys() const {
    return grouping_set_keys_;
  }
  [[nodiscard]] const std::vector<std::vector<size_t>>& GroupingSets() const {
    return grouping_sets_;
  }
  void SetHaving(Expression v) { Set(having_, std::move(v), true); }
  void AddWithQuery(std::string name, std::shared_ptr<SelectStatement> query) {
    with_query_order_.push_back(name);
    with_queries_.emplace(std::move(name), std::move(query));
    MarkComplex();
  }
  void AddRecursiveWithQuery(std::string name,
                             std::shared_ptr<SelectStatement> query) {
    recursive_with_queries_.insert(name);
    AddWithQuery(std::move(name), std::move(query));
  }
  void RemoveWithQuery(const std::string& name) {
    with_queries_.erase(name);
    std::erase(with_query_order_, name);
    runtime_id_.Bump();
  }
  void ReplaceWithQuery(const std::string& name,
                        std::shared_ptr<SelectStatement> query) {
    if (auto it = with_queries_.find(name); it != with_queries_.end()) {
      it->second = std::move(query);
      runtime_id_.Bump();
    }
  }
  void ClearWithQueries() {
    with_queries_.clear();
    with_query_order_.clear();
    recursive_with_queries_.clear();
    recursive_depth_specs_.clear();
    runtime_id_.Bump();
  }
  [[nodiscard]] bool IsRecursiveWith(const std::string& name) const {
    return recursive_with_queries_.contains(name);
  }
  [[nodiscard]] const RecursiveDepthSpec* RecursiveDepthOf(
      const std::string& name) const {
    const auto it = recursive_depth_specs_.find(name);
    return it == recursive_depth_specs_.end() ? nullptr : &it->second;
  }
  void SetRecursiveDepth(const std::string& name, RecursiveDepthSpec spec) {
    recursive_depth_specs_[name] = std::move(spec);
    runtime_id_.Bump();
  }
  [[nodiscard]] const std::vector<std::string>& WithQueryOrder() const {
    return with_query_order_;
  }
  const Expression& Qualify() const { return qualify_; }
  void SetQualify(Expression v) { Set(qualify_, std::move(v), true); }
  void SetOrderBy(std::vector<OrderByTerm> v) { Set(order_by_, std::move(v)); }
  const std::vector<std::shared_ptr<SelectStatement>>& UnionAll() const {
    return union_all_;
  }
  const std::vector<SetOperationKind>& SetOperationKinds() const {
    return set_operation_kinds_;
  }
  const std::vector<SetOperationMatch>& Matches() const {
    return set_operation_matches_;
  }
  [[nodiscard]] SetOperationMatch MatchFor(size_t pair_index) const {
    if (pair_index < set_operation_matches_.size()) {
      const SetOperationMatch& m = set_operation_matches_[pair_index];
      if (has_explicit_matches_ || m.by_name || m.corresponding ||
          !m.columns.empty()) {
        return m;
      }
    }
    SetOperationMatch fallback;
    fallback.by_name = union_by_name_;
    return fallback;
  }
  void SetExplicitMatches(bool v) { Set(has_explicit_matches_, v); }
  [[nodiscard]] bool HasExplicitMatches() const {
    return has_explicit_matches_;
  }
  void AddSetOperation(SetOperationKind kind,
                       std::shared_ptr<SelectStatement> query,
                       SetOperationMatch match = {}) {
    set_operation_kinds_.push_back(kind);
    union_all_.push_back(std::move(query));
    set_operation_matches_.push_back(std::move(match));
    MarkComplex();
  }
  void AddUnionAll(std::shared_ptr<SelectStatement> query) {
    AddSetOperation(SetOperationKind::kUnionAll, std::move(query));
  }
  void MarkUnionDistinct(bool by_name = false) {
    union_distinct_ = true;
    Set(union_by_name_, by_name);
  }
  [[nodiscard]] bool UnionDistinct() const { return union_distinct_; }
  [[nodiscard]] bool UnionByName() const { return union_by_name_; }
  [[nodiscard]] const std::shared_ptr<SetOperationTree>& GetSetOperationTree()
      const {
    return set_operation_tree_;
  }
  void SetSetOperationTree(std::shared_ptr<SetOperationTree> v) {
    Set(set_operation_tree_, std::move(v), true);
  }
  void ClearUnionAll() {
    union_all_.clear();
    set_operation_kinds_.clear();
    set_operation_matches_.clear();
    set_operation_tree_.reset();
    runtime_id_.Bump();
  }
  void ClearUnionDistinct() {
    union_distinct_ = false;
    Set(union_by_name_, false);
  }
  void MarkComplex() {
    complex_ = true;
    runtime_id_.Bump();
  }
  [[nodiscard]] uint64_t RuntimeId() const noexcept {
    return runtime_id_.value;
  }

  // Recomputed on each call so shared child mutations stay visible.
  std::string Fingerprint() const {
    std::ostringstream s;
    auto str = [&](std::string_view t) { s << t.size() << ':' << t << ';'; };
    auto sub = [&](const SelectStatement* p) {
      s << (p != nullptr ? p->Fingerprint() : "<null>");
    };
    auto expr = [&](auto& self, const Expression& e) -> void {
      if (!e) {
        s << "<null>;";
        return;
      }
      auto walk = [&](auto& wself, const Expression& n) -> void {
        if (!n) {
          return;
        }
        const TypeTag t = n->Type();
        if (t == TypeTag::kQueryExp || t == TypeTag::kAggregateExp ||
            t == TypeTag::kWindowFunctionExp) {
          self(self, n);
          return;
        }
        for (const Expression& c : ExpressionChildren(n)) {
          wself(wself, c);
        }
      };
      auto walk_kids = [&](const Expression& n) {
        for (const Expression& c : ExpressionChildren(n)) {
          walk(walk, c);
        }
      };
      const TypeTag tag = e->Type();
      s << 'e' << static_cast<int>(tag) << ':';
      if (tag == TypeTag::kQueryExp) {
        const auto& q = e->AsQueryExpression();
        s << "q=";
        sub(q.Query().get());
        s << ':' << q.Exists() << ':' << q.Negated() << ':'
          << static_cast<int>(q.Op()) << ':' << static_cast<int>(q.Mode())
          << ':' << q.ArrayResult() << ':';
        str(q.ArrayElementSqlType());
        self(self, q.Test());
      } else if (tag == TypeTag::kAggregateExp) {
        const auto& a = e->AsAggregateExpression();
        str(e->ToString());
        str(a.ArrayElementSqlType());
        s << a.InnerGroupBy().size() << ';';
        for (const Expression& item : a.InnerGroupBy()) {
          self(self, item);
        }
        s << a.InnerOrderBy().size() << ';';
        for (const auto& term : a.InnerOrderBy()) {
          self(self, term.expression);
          stmt_detail::AppendNulls(s, term.ascending, term.nulls_first);
        }
        walk(walk, a.Child());
        walk(walk, a.SecondaryArg());
        for (const Expression& arg : a.TrailingArgs()) {
          walk(walk, arg);
        }
        walk(walk, a.WhereFilter());
        walk(walk, a.HavingCondition());
      } else if (tag == TypeTag::kWindowFunctionExp) {
        const auto& w = e->AsWindowFunctionCallExpression();
        str(e->ToString());
        s << w.respect_nulls << ':' << w.ignore_nulls << ';';
        self(self, w.where_filter);
        walk_kids(e);
      } else {
        s << e->ToString();
        walk_kids(e);
      }
      s << ';';
    };
    auto emit_e = [&](const Expression& e) { expr(expr, e); };
    s << "select;";
    for (const NamedExpression& item : select_list_) {
      str(item.name);
      emit_e(item.expression);
      if (item.star_modifiers) {
        s << "star_mod;ex=";
        for (const std::string& ex : item.star_modifiers->except_columns) {
          str(ex);
        }
        s << "rep=";
        for (const StarReplaceItem& rep : item.star_modifiers->replace_items) {
          str(rep.column);
          emit_e(rep.expression);
        }
      }
    }
    s << "from;";
    for (const std::string& table : from_clause_) {
      str(table);
    }
    auto emit_src = [&](auto& self, const SelectSource& src) -> void {
      str(src.table);
      str(src.alias);
      s << "q=";
      sub(src.query.get());
      s << ";j=" << static_cast<int>(src.join_type) << ';';
      emit_e(src.join_condition);
      emit_e(src.unnest);
      str(src.offset_alias);
      s << src.is_lateral << src.from_nested_join;
      if (!src.nested_sources.empty()) {
        s << "[nested:" << src.nested_sources.size() << ":";
        for (const SelectSource& nested : src.nested_sources) {
          self(self, nested);
        }
        s << "]";
      }
      s << ';';
      for (const std::string& col : src.using_columns) {
        str(col);
      }
      stmt_detail::DumpOptionalSample(src.sample, s);
      s << ';';
    };
    for (const SelectSource& src : sources_) {
      emit_src(emit_src, src);
    }
    s << "where;";
    emit_e(where_clause_);
    s << "order;";
    for (const OrderByTerm& term : order_by_) {
      emit_e(term.expression);
      stmt_detail::AppendNulls(s, term.ascending, term.nulls_first);
    }
    s << "limit;" << has_limit_ << ':' << limit_ << ':' << offset_
      << ";distinct;" << distinct_ << ';';
    for (const Expression& e : distinct_on_) {
      emit_e(e);
    }
    s << "ties;" << with_ties_ << ";aliases;";
    std::vector<std::pair<std::string, std::string>> aliases(aliases_.begin(),
                                                             aliases_.end());
    std::ranges::sort(aliases);
    for (const auto& [alias, table] : aliases) {
      str(alias);
      str(table);
    }
    s << "group;" << group_all_ << ':' << group_by_all_ << ';';
    for (const Expression& e : group_by_) {
      emit_e(e);
    }
    if (!grouping_sets_.empty()) {
      s << "gsets;" << grouping_set_keys_.size() << ':';
      for (const Expression& e : grouping_set_keys_) {
        emit_e(e);
      }
      s << grouping_sets_.size() << ':';
      for (const auto& set : grouping_sets_) {
        s << '[';
        for (size_t idx : set) {
          s << idx << ',';
        }
        s << ']';
      }
    }
    s << "having;";
    emit_e(having_);
    s << "qualify;";
    emit_e(qualify_);
    s << "with;";
    for (const std::string& name : with_query_order_) {
      str(name);
      s << "recursive=" << IsRecursiveWith(name) << ';';
      const auto it = with_queries_.find(name);
      sub(it != with_queries_.end() ? it->second.get() : nullptr);
      if (const auto d = recursive_depth_specs_.find(name);
          d != recursive_depth_specs_.end()) {
        s << ':' << d->second.column << ':' << d->second.lower << ':'
          << d->second.upper;
      }
      s << ';';
    }
    s << "union;";
    for (size_t i = 0; i < union_all_.size(); ++i) {
      const auto kind = i < set_operation_kinds_.size()
                            ? set_operation_kinds_[i]
                            : SetOperationKind::kUnionAll;
      s << static_cast<int>(kind) << ';';
      if (i < set_operation_matches_.size()) {
        const SetOperationMatch& m = set_operation_matches_[i];
        s << m.corresponding << m.by_name << ':';
        for (const std::string& col : m.columns) {
          str(col);
        }
      }
      sub(union_all_[i].get());
      s << ';';
    }
    s << "union_flags;" << union_distinct_ << ':' << union_by_name_
      << ";struct;" << as_struct_ << ";complex;" << complex_ << ";forupdate;"
      << for_update_ << ";tree;";
    AppendSetOperationTreeFingerprint(s, set_operation_tree_.get(), this);
    s << ';';
    return s.str();
  }

  void Dump(std::ostream& o) const override {
    auto de = [&](const Expression& e) { stmt_detail::DumpExpr(o, e); };
    o << "select=[";
    stmt_detail::DumpJoin(o, select_list_);
    o << "] from=[";
    stmt_detail::DumpJoin(o, from_clause_);
    o << "] where=";
    stmt_detail::DumpExpr(o, where_clause_, "(null)");
    o << (for_update_ ? " for_update=true" : "");
    for (const SelectSource& src : sources_) {
      if (src.sample) {
        o << " sample=";
        src.sample->Dump(o);
      }
    }
    o << (distinct_ ? " distinct=true" : "");
    if (!distinct_on_.empty()) {
      stmt_detail::DumpBracketed(o, " distinct_on=", distinct_on_, de);
    }
    if (group_all_ || !group_by_.empty()) {
      o << " group_by=[" << (group_all_ ? "ALL" : "");
      stmt_detail::DumpJoin(o, group_by_, de);
      o << ']';
    }
    if (!grouping_sets_.empty()) {
      o << " grouping_sets=" << grouping_sets_.size();
    }
    if (having_) {
      o << " having=" << *having_;
    }
    if (qualify_) {
      o << " qualify=" << *qualify_;
    }
    if (!order_by_.empty()) {
      stmt_detail::DumpBracketed(o, " order_by=", order_by_,
                                 [&](const OrderByTerm& t) {
                                   de(t.expression);
                                   o << (t.ascending ? " ASC" : " DESC");
                                 });
    }
    if (has_limit_) {
      o << " limit=" << limit_;
    }
    if (offset_ != 0) {
      o << " offset=" << offset_;
    }
    if (!with_queries_.empty()) {
      stmt_detail::DumpBracketed(
          o, " with=", with_queries_, [&](const auto& kv) {
            o << kv.first
              << (recursive_with_queries_.contains(kv.first) ? " RECURSIVE"
                                                             : "");
          });
    }
    if (!union_all_.empty()) {
      o << " union_branches=" << union_all_.size()
        << (union_distinct_ ? " distinct" : "")
        << (union_by_name_ ? " by_name" : "");
    }
  }

 private:
  template <typename T>
  void Set(T& dst, T val, bool mark_complex = false) {
    dst = std::move(val);
    if (mark_complex) {
      complex_ = true;
    }
    runtime_id_.Bump();
  }

  std::vector<NamedExpression> select_list_;
  std::vector<std::string> from_clause_;
  Expression where_clause_;
  std::vector<OrderByTerm> order_by_;
  size_t limit_{0};
  bool has_limit_{false};
  size_t offset_{0};
  bool distinct_{false};
  std::vector<Expression> distinct_on_;
  bool with_ties_{false};
  bool for_update_{false};
  std::unordered_map<std::string, std::string> aliases_;
  std::vector<SelectSource> sources_;
  std::vector<Expression> group_by_;
  std::vector<size_t> group_by_ordinals_;
  std::vector<Expression> grouping_set_keys_;
  std::vector<std::vector<size_t>> grouping_sets_;
  bool group_all_{false};
  bool group_by_all_{false};
  Expression having_, qualify_;
  std::unordered_map<std::string, std::shared_ptr<SelectStatement>>
      with_queries_;
  std::vector<std::string> with_query_order_;
  std::unordered_set<std::string> recursive_with_queries_;
  std::unordered_map<std::string, RecursiveDepthSpec> recursive_depth_specs_;
  std::vector<std::shared_ptr<SelectStatement>> union_all_;
  std::vector<SetOperationKind> set_operation_kinds_;
  std::vector<SetOperationMatch> set_operation_matches_;
  std::shared_ptr<SetOperationTree> set_operation_tree_;
  bool union_distinct_{false};
  bool union_by_name_{false};
  bool has_explicit_matches_{false};
  bool as_struct_{false};
  bool complex_{false};
  struct RuntimeInstanceId {
    uint64_t value{Next()};
    RuntimeInstanceId() = default;
    RuntimeInstanceId(const RuntimeInstanceId& /*unused*/) noexcept {}
    RuntimeInstanceId(RuntimeInstanceId&& /*unused*/) noexcept {}
    RuntimeInstanceId& operator=(const RuntimeInstanceId& o) noexcept {
      if (this != &o) {
        Bump();
      }
      return *this;
    }
    RuntimeInstanceId& operator=(RuntimeInstanceId&& o) noexcept {
      if (this != &o) {
        Bump();
      }
      return *this;
    }
    ~RuntimeInstanceId() = default;
    void Bump() noexcept { value = Next(); }
    static uint64_t Next() noexcept {
      static std::atomic<uint64_t> next{1};
      return next.fetch_add(1, std::memory_order_relaxed);
    }
  };
  RuntimeInstanceId runtime_id_;
};

struct SetOperationTree {
  std::shared_ptr<SelectStatement> first;
  std::vector<std::shared_ptr<SelectStatement>> branches;
  std::vector<SetOperationKind> kinds;
  std::vector<SetOperationMatch> matches;
  bool grouped{false};
  bool disjoint_ordered_by_head{false};
};

inline void AppendSetOperationTreeFingerprint(std::ostringstream& stream,
                                              const SetOperationTree* tree,
                                              const SelectStatement* self) {
  if (tree == nullptr) {
    stream << "<null>";
    return;
  }
  auto emit_ref = [&](const SelectStatement* p) {
    if (p == nullptr) {
      stream << "<null>";
    } else if (p == self) {
      stream << "<self>";
    } else {
      stream << p->Fingerprint();
    }
  };
  stream << "g=" << tree->grouped << ";d=" << tree->disjoint_ordered_by_head
         << ";first=";
  emit_ref(tree->first.get());
  stream << ";branches=" << tree->branches.size() << ';';
  for (size_t i = 0; i < tree->branches.size(); ++i) {
    const auto kind =
        i < tree->kinds.size() ? tree->kinds[i] : SetOperationKind::kUnionAll;
    stream << static_cast<int>(kind) << ':';
    if (i < tree->matches.size()) {
      const SetOperationMatch& m = tree->matches[i];
      stream << m.by_name << ',' << m.corresponding << ',';
      for (const std::string& col : m.columns) {
        stream << col << ',';
      }
      stream << ':';
    }
    emit_ref(tree->branches[i].get());
    stream << ';';
  }
}

enum class InsertMode : uint8_t { kDefault, kIgnore, kUpdate, kReplace };

enum class OnConflictAction : uint8_t {
  kNone = 0,
  kDoNothing = 1,
  kDoUpdate = 2,
};

struct OnConflictClause {
  OnConflictAction action{OnConflictAction::kNone};
  std::vector<std::string> conflict_columns;
  std::vector<std::pair<std::string, Expression>> conflict_updates;
  Expression conflict_where;
};

class InsertStatement : public Statement {
 public:
  InsertStatement(std::string table_name,
                  std::vector<std::vector<Expression>> values,
                  std::vector<std::string> columns = {})
      : Statement(StatementType::kInsert),
        table_name_(std::move(table_name)),
        values_(std::move(values)),
        columns_(std::move(columns)) {}
  [[nodiscard]] const std::string& TableName() const { return table_name_; }
  std::vector<std::vector<Expression>>& MutableValues() { return values_; }
  [[nodiscard]] const std::vector<std::vector<Expression>>& Values() const {
    return values_;
  }
  [[nodiscard]] const std::vector<std::string>& Columns() const {
    return columns_;
  }
  [[nodiscard]] const std::shared_ptr<SelectStatement>& Query() const {
    return query_;
  }
  void SetQuery(std::shared_ptr<SelectStatement> q) { query_ = std::move(q); }
  [[nodiscard]] InsertMode Mode() const { return mode_; }
  void SetMode(InsertMode mode) { mode_ = mode; }
  OnConflictClause& MutableOnConflict() { return on_conflict_; }
  void SetOnConflict(OnConflictClause c) { on_conflict_ = std::move(c); }
  [[nodiscard]] bool HasOnConflict() const {
    return on_conflict_.action != OnConflictAction::kNone;
  }
  [[nodiscard]] const std::vector<NamedExpression>& Returning() const {
    return returning_;
  }
  std::vector<NamedExpression>& MutableReturning() { return returning_; }
  void SetReturning(std::vector<NamedExpression> r) {
    returning_ = std::move(r);
  }
  [[nodiscard]] bool HasReturning() const { return !returning_.empty(); }
  [[nodiscard]] int64_t AssertRowsModified() const {
    return assert_rows_modified_;
  }
  void SetAssertRowsModified(int64_t n) { assert_rows_modified_ = n; }
  [[nodiscard]] bool HasAssert() const { return assert_rows_modified_ >= 0; }
  void Dump(std::ostream& o) const override {
    static constexpr std::array<const char*, 4> kModes = {"default", "ignore",
                                                          "update", "replace"};
    o << "table=" << table_name_
      << " mode=" << kModes[static_cast<size_t>(mode_)];
    if (!columns_.empty()) {
      o << " columns=[";
      stmt_detail::DumpJoin(o, columns_);
      o << ']';
    }
    if (assert_rows_modified_ >= 0) {
      o << " assert_rows_modified=" << assert_rows_modified_;
    }
    o << " values=[";
    stmt_detail::DumpJoin(
        o, values_,
        [&](const auto& row) {
          o << '(';
          stmt_detail::DumpJoin(o, row, [&](const Expression& e) {
            stmt_detail::DumpExpr(o, e);
          });
          o << ')';
        },
        "; ");
    if (query_) {
      o << "query={" << *query_ << '}';
    }
    o << ']';
    if (HasOnConflict()) {
      o << " on_conflict=";
      if (!on_conflict_.conflict_columns.empty()) {
        o << '(';
        stmt_detail::DumpJoin(o, on_conflict_.conflict_columns);
        o << ") ";
      }
      if (on_conflict_.action == OnConflictAction::kDoNothing) {
        o << "DO NOTHING";
      } else {
        o << "DO UPDATE SET ";
        stmt_detail::DumpJoin(o, on_conflict_.conflict_updates,
                              [&](const auto& kv) {
                                o << kv.first << " = ";
                                stmt_detail::DumpExpr(o, kv.second);
                              });
        if (on_conflict_.conflict_where) {
          o << " WHERE " << *on_conflict_.conflict_where;
        }
      }
    }
    if (!returning_.empty()) {
      stmt_detail::DumpBracketed(o, " returning=", returning_,
                                 [&](const NamedExpression& r) {
                                   stmt_detail::DumpExpr(o, r.expression);
                                   if (!r.name.empty()) {
                                     o << " AS " << r.name;
                                   }
                                 });
    }
  }

 private:
  std::string table_name_;
  std::vector<std::vector<Expression>> values_;
  std::vector<std::string> columns_;
  std::shared_ptr<SelectStatement> query_;
  InsertMode mode_{InsertMode::kDefault};
  OnConflictClause on_conflict_;
  std::vector<NamedExpression> returning_;
  int64_t assert_rows_modified_{-1};
};

struct NestedDmlItem {
  enum class Kind : uint8_t { kDelete, kUpdate, kInsert };
  Kind kind{Kind::kDelete};
  std::string target_path;
  Expression predicate, set_value;
  std::vector<std::vector<Expression>> insert_values;
  std::shared_ptr<SelectStatement> insert_query;
  int64_t assert_rows_modified{-1};
};

class UpdateStatement : public Statement {
 public:
  UpdateStatement(std::string table_name,
                  std::vector<std::pair<ColumnName, Expression>> set_clause,
                  Expression where_clause)
      : Statement(StatementType::kUpdate),
        table_name_(std::move(table_name)),
        set_clause_(std::move(set_clause)),
        where_clause_(std::move(where_clause)) {}
  [[nodiscard]] const std::string& TableName() const { return table_name_; }
  [[nodiscard]] const std::string& Alias() const { return alias_; }
  void SetAlias(std::string alias) { alias_ = std::move(alias); }
  [[nodiscard]] const std::vector<std::pair<ColumnName, Expression>>&
  SetClause() const {
    return set_clause_;
  }
  std::vector<std::pair<ColumnName, Expression>>& MutableSetClause() {
    return set_clause_;
  }
  [[nodiscard]] const Expression& WhereClause() const { return where_clause_; }
  [[nodiscard]] const std::vector<NestedDmlItem>& NestedItems() const {
    return nested_items_;
  }
  void SetNestedItems(std::vector<NestedDmlItem> items) {
    nested_items_ = std::move(items);
  }
  [[nodiscard]] bool HasNestedDml() const { return !nested_items_.empty(); }
  [[nodiscard]] int64_t AssertRowsModified() const {
    return assert_rows_modified_;
  }
  void SetAssertRowsModified(int64_t n) { assert_rows_modified_ = n; }
  [[nodiscard]] bool HasAssert() const { return assert_rows_modified_ >= 0; }
  void Dump(std::ostream& o) const override {
    o << "table=" << table_name_;
    if (!alias_.empty()) {
      o << " as=" << alias_;
    }
    stmt_detail::DumpBracketed(o, " set=", set_clause_, [&](const auto& kv) {
      o << kv.first << " = ";
      stmt_detail::DumpExpr(o, kv.second);
    });
    o << " where=";
    stmt_detail::DumpExpr(o, where_clause_, "(null)");
    if (assert_rows_modified_ >= 0) {
      o << " assert_rows_modified=" << assert_rows_modified_;
    }
    if (!nested_items_.empty()) {
      o << " nested_dml=" << nested_items_.size();
      for (const NestedDmlItem& item : nested_items_) {
        o << " [" << static_cast<int>(item.kind) << ':' << item.target_path;
        if (item.assert_rows_modified >= 0) {
          o << " assert_rows_modified=" << item.assert_rows_modified;
        }
        o << ']';
      }
    }
  }

 private:
  std::string table_name_, alias_;
  std::vector<std::pair<ColumnName, Expression>> set_clause_;
  Expression where_clause_;
  std::vector<NestedDmlItem> nested_items_;
  int64_t assert_rows_modified_{-1};
};

enum class MergeActionKind : uint8_t { kSkip, kUpdate, kDelete, kInsert };

struct MergeAction {
  MergeActionKind kind{MergeActionKind::kSkip};
  std::vector<std::pair<ColumnName, Expression>> set_clause;
  std::vector<std::string> insert_columns;
  std::vector<Expression> insert_values;
};

struct MergeWhenClause {
  enum class MatchType : uint8_t {
    kMatched,
    kNotMatchedByTarget,
    kNotMatchedBySource,
  };
  MatchType match_type{MatchType::kMatched};
  Expression condition;
  MergeAction action;
};

class MergeStatement : public Statement {
 public:
  MergeStatement(std::string target_table,
                 std::shared_ptr<SelectStatement> source,
                 std::string source_alias, Expression on_condition)
      : Statement(StatementType::kMerge),
        target_table_(std::move(target_table)),
        source_(std::move(source)),
        source_alias_(std::move(source_alias)),
        on_condition_(std::move(on_condition)) {}
  [[nodiscard]] const std::string& TargetTable() const { return target_table_; }
  [[nodiscard]] const std::string& TargetAlias() const { return target_alias_; }
  void SetTargetAlias(std::string alias) { target_alias_ = std::move(alias); }
  [[nodiscard]] const std::shared_ptr<SelectStatement>& Source() const {
    return source_;
  }
  [[nodiscard]] const std::string& SourceAlias() const { return source_alias_; }
  [[nodiscard]] const Expression& OnCondition() const { return on_condition_; }
  [[nodiscard]] bool DesugaredFromUpdate() const {
    return desugared_from_update_;
  }
  void SetDesugaredFromUpdate(bool v) { desugared_from_update_ = v; }
  [[nodiscard]] const std::vector<MergeWhenClause>& Clauses() const {
    return clauses_;
  }
  void SetClauses(std::vector<MergeWhenClause> c) { clauses_ = std::move(c); }
  void Dump(std::ostream& o) const override {
    o << "target=" << target_table_;
    if (!target_alias_.empty()) {
      o << " as=" << target_alias_;
    }
    o << " using=" << source_alias_
      << " on=" << (on_condition_ ? on_condition_->ToString() : "(null)")
      << " clauses=" << clauses_.size()
      << (desugared_from_update_ ? " desugared_from_update=true" : "");
  }

 private:
  std::string target_table_, target_alias_;
  std::shared_ptr<SelectStatement> source_;
  std::string source_alias_;
  Expression on_condition_;
  bool desugared_from_update_{false};
  std::vector<MergeWhenClause> clauses_;
};

class DeleteStatement : public Statement {
 public:
  DeleteStatement(std::string table_name, Expression where_clause)
      : Statement(StatementType::kDelete),
        table_name_(std::move(table_name)),
        where_clause_(std::move(where_clause)) {}
  [[nodiscard]] const std::string& TableName() const { return table_name_; }
  [[nodiscard]] const std::string& Alias() const { return alias_; }
  void SetAlias(std::string alias) { alias_ = std::move(alias); }
  [[nodiscard]] const Expression& WhereClause() const { return where_clause_; }
  [[nodiscard]] int64_t AssertRowsModified() const {
    return assert_rows_modified_;
  }
  void SetAssertRowsModified(int64_t n) { assert_rows_modified_ = n; }
  [[nodiscard]] bool HasAssert() const { return assert_rows_modified_ >= 0; }
  void Dump(std::ostream& o) const override {
    o << "table=" << table_name_;
    if (!alias_.empty()) {
      o << " as=" << alias_;
    }
    o << " where=";
    stmt_detail::DumpExpr(o, where_clause_, "(null)");
    if (assert_rows_modified_ >= 0) {
      o << " assert_rows_modified=" << assert_rows_modified_;
    }
  }

 private:
  std::string table_name_, alias_;
  Expression where_clause_;
  int64_t assert_rows_modified_{-1};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_STATEMENT_HPP
