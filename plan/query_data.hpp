/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PLAN_QUERY_DATA_HPP
#define TINYLAMB_PLAN_QUERY_DATA_HPP

#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class PlanBase;
class TransactionContext;
using Plan = std::shared_ptr<PlanBase>;

// Eagerly materialized CTE (M4) shared across reference sites.
struct MaterializedCte {
  Schema schema;
  std::shared_ptr<const std::vector<Row>> rows;

  [[nodiscard]] const std::vector<Row>& Rows() const {
    static const std::vector<Row> kEmpty;
    return rows ? *rows : kEmpty;
  }
};

// Opaque recursive-CTE leaf (M4); executed via worktable driver.
struct RecursiveCteRef {
  std::shared_ptr<const SelectStatement> body;
  Schema output_schema;
  std::optional<RecursiveDepthSpec> depth_spec;
};

// Lifted CTE layer (M4): materialized cells or opaque recursive leaves.
struct LiftedCtes {
  std::unordered_map<std::string, std::shared_ptr<MaterializedCte>> cells;
  std::unordered_map<std::string, RecursiveCteRef> recursive;
  std::unordered_set<std::string> covered;
  bool fully_covered = false;
};

struct QueryData {
 public:
  QueryData() = default;
  QueryData(std::vector<std::string> from, Expression where,
            std::vector<NamedExpression> select)
      : from_(std::move(from)),
        where_(std::move(where)),
        select_(std::move(select)) {}

  friend std::ostream& operator<<(std::ostream& o, const QueryData& q) {
    auto csv = [&](const auto& vec) {
      for (size_t i = 0; i < vec.size(); ++i) {
        if (0 < i) {
          o << ", ";
        }
        o << vec[i];
      }
    };
    auto opt_expr = [&](const Expression& e) {
      if (e) {
        o << *e;
      } else {
        o << "(none)";
      }
    };
    o << "SELECT\n  ";
    csv(q.select_);
    o << "\nFROM\n  ";
    csv(q.from_);
    o << "\nWHERE\n  ";
    opt_expr(q.where_);
    for (const OuterJoinEdge& edge : q.outer_joins_) {
      o << "\nOUTER JOIN " << q.from_[edge.right_index] << " ON ";
      opt_expr(edge.on_condition);
    }
    for (const auto& [alias, cte] : q.lifted_ctes_.cells) {
      o << "\nMATERIALIZED " << alias
        << " rows=" << (cte ? cte->Rows().size() : 0);
    }
    for (const auto& [alias, ref] : q.lifted_ctes_.recursive) {
      o << "\nRECURSIVE " << alias << " schema=" << ref.output_schema;
      if (ref.depth_spec) {
        o << " depth=" << ref.depth_spec->column << "[" << ref.depth_spec->lower
          << "," << ref.depth_spec->upper << "]";
      }
      if (ref.body) {
        o << " body=SELECT[";
        csv(ref.body->SelectList());
        o << "] FROM[";
        csv(ref.body->FromClause());
        o << "]";
        if (ref.body->WhereClause()) {
          o << " WHERE " << *ref.body->WhereClause();
        }
      }
    }
    for (const auto& [alias, derived] : q.derived_plans_) {
      o << "\nDERIVED " << alias << " rows=" << (derived ? 1 : 0);
    }
    return o << ";";
  }
  Status Rewrite(TransactionContext& ctx);
  // Records `status` in the return slot; kAmbiguousQuery also captures the
  // colliding column name from `ambiguous_names` (single-entry sets only)
  // into ambiguous_column_ so error messages can name it.
  Status RecordAmbiguousColumn(
      Status status, const std::unordered_set<std::string>& ambiguous_names);
  std::vector<std::string> from_;
  Expression where_;
  std::vector<NamedExpression> select_;
  // Resolved column keys supplied by the grouped-SQL bridge. Aggregation
  // outputs contain these keys followed by select_'s aggregate targets.
  std::vector<Expression> grouping_keys_;
  Expression having_;
  std::unordered_map<std::string, std::string> aliases_;
  // QUALIFY clause (window-filter). Like WHERE it filters rows, but it
  // evaluates after window functions; the optimizer lowers it to a Selection
  // above the kWindow nodes. Empty for statements without QUALIFY.
  Expression qualify_;
  // Outer-join edges in FROM order (M6+1). Entry i joins the accumulated
  // left-deep input with from_[right_index] using on_condition as the ON
  // predicate; join_kind mirrors LogicalExpression::join_type (0 = LEFT,
  // 1 = RIGHT, 2 = FULL). Empty for inner/cross-only queries, whose ON
  // conditions are folded into where_ instead. ON must never be folded into
  // where_: for an outer join ON filters before NULL padding while WHERE
  // filters after it.
  struct OuterJoinEdge {
    size_t right_index{0};
    uint8_t join_kind{0};
    Expression on_condition{};
  };
  std::vector<OuterJoinEdge> outer_joins_;
  // Explicit join subtree for parenthesized joins (e.g. `a LEFT JOIN (b JOIN
  // c)`). Leaf nodes have left == nullptr && right == nullptr and index into
  // `from_`. Join nodes have join_kind: 0=LEFT, 1=RIGHT, 2=FULL, 3=INNER,
  // 4=CROSS.
  struct JoinTreeNode {
    size_t from_index{0};
    uint8_t join_kind{4};
    Expression on_condition{};
    std::shared_ptr<JoinTreeNode> left;
    std::shared_ptr<JoinTreeNode> right;
  };
  std::shared_ptr<JoinTreeNode> join_tree_;
  // Lifted CTE layer (M4): shared eager cells and opaque recursive leaves
  // keyed by FROM-alias. Empty for statements without lifted CTEs. Plans
  // embedding eager cells must never enter the plan cache (rows are data);
  // the lifter disarms the fill site when it builds any.
  LiftedCtes lifted_ctes_;
  // Optimized non-correlated derived subqueries (e.g., grouped or windowed
  // subqueries) keyed by FROM relation alias. Treated as opaque leaves in the
  // memo (like lifted CTEs) and never inserted into the compiled plan cache.
  std::unordered_map<std::string, Plan> derived_plans_;
  // UPDATE/DELETE executors need the physical row position. An index-only
  // scan deliberately has no table row position and must not be selected.
  bool require_row_position_{false};
  // Default scans wait briefly for a conflicting writer. DELETE and an
  // explicit FOR UPDATE NOWAIT policy override this to avoid row-lock convoy.
  bool wait_for_write_intent_{true};
  std::vector<Expression> order_expressions_;
  std::vector<bool> order_ascending_;
  // Explicit NULLS FIRST/LAST per ORDER BY term. An absent entry preserves
  // the SQL default (NULLS FIRST for ASC, NULLS LAST for DESC).
  std::vector<std::optional<bool>> order_nulls_first_;
  std::unordered_map<std::string, TableSampleSpec> samples_;
  bool distinct_{false};
  // LIMIT/OFFSET made visible to the optimizer. std::nullopt denotes no LIMIT
  // (unbounded / offset-only); std::optional<size_t>{0} denotes explicit
  // LIMIT 0. The plan may fold them into a LimitPlan; the engine skips its own
  // wrapper when the plan reports EnforcesLimit (D6).
  std::optional<size_t> limit_count_{std::nullopt};
  size_t limit_offset_{0};
  bool with_ties_{false};
  // Bare name of the ambiguous column that made Rewrite fail with
  // kAmbiguousQuery (empty when several names collide or nothing matched).
  std::string ambiguous_column_;
  // Resolved proto message types (e.g. "googlesql_test.TestExtraPB") for
  // single-column proto value tables/CTEs/derived sources, keyed by FROM
  // relation identity or lowercase table name.
  std::unordered_map<std::string, std::string> proto_value_table_types_;
  // FROM relation identities (or lowercase CTE/table names) that are
  // single-column scalar value tables (SELECT AS VALUE ...).
  std::unordered_set<std::string> scalar_value_relations_;
};

// Tracks proto value tables created via CREATE TABLE ... AS SELECT AS <proto>
// so QueryData/SqlEngine resolve field lists from ProtoSchema rather than
// hardcoded fixture names.
void RegisterProtoValueTable(uint64_t catalog_instance_id,
                             std::string_view physical_table,
                             std::string_view proto_type_name);
void UnregisterProtoValueTable(uint64_t catalog_instance_id,
                               std::string_view physical_table);
[[nodiscard]] std::optional<std::string> LookupProtoValueTable(
    uint64_t catalog_instance_id, std::string_view physical_table);
[[nodiscard]] std::string ExtractProtoValueTableTypeFromSelect(
    const SelectStatement& select, uint64_t catalog_instance_id,
    const std::unordered_map<std::string, std::string>* known_relations =
        nullptr);
[[nodiscard]] bool IsScalarValueTableSelect(const SelectStatement& select);

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_QUERY_DATA_HPP
