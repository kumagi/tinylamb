/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_OPTIMIZER_HPP
#define TINYLAMB_OPTIMIZER_HPP

#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/status_or.hpp"
#include "expression/rewrite.hpp"
#include "plan/cascades.hpp"

namespace tinylamb {
class ExecutorBase;
class TransactionContext;
class PlanBase;
struct QueryData;
class SelectStatement;
using Plan = std::shared_ptr<PlanBase>;

struct OptimizerOptions {
  cascades::RuleSet relational_rules;
  ExpressionRuleSet expression_rules;
  std::vector<cascades::ImplementationRule> extra_implementation_rules;
  std::unordered_set<std::string> disabled_implementation_rules;
  cascades::AccessMethod access_method{cascades::AccessMethod::kAny};
  bool dump_memo{false};
  size_t search_step_budget{0};  // 0 = unlimited (still bounded by cap)
  size_t operator_memory_budget_bytes{0};
  bool allow_snapshot_proof_scans{true};

  [[nodiscard]] static const OptimizerOptions& Default() {
    static const OptimizerOptions options = [] {
      OptimizerOptions built;
      built.relational_rules = cascades::RuleSet::Default();
      built.expression_rules = ExpressionRuleSet::Default();
      return built;
    }();
    return options;
  }
};

class Optimizer {
 public:
  explicit Optimizer() = default;

  static StatusOr<Plan> Optimize(const QueryData& query,
                                 TransactionContext& ctx);
  static StatusOr<Plan> Optimize(const QueryData& input_query,
                                 TransactionContext& ctx,
                                 const OptimizerOptions& opts);
  // Syntactic admission shared by SQL routing and the grouped memo bridge.
  static bool SupportsGrouping(const std::vector<Expression>& keys,
                               const std::vector<NamedExpression>& outputs);
  // Plan simple grouped SQL with the scan and aggregation in one memo.
  // The narrow column-key/scalar-aggregate contract declines richer SQL shapes.
  static StatusOr<Plan> OptimizeGrouping(
      const QueryData& core, const Plan& input,
      const std::vector<Expression>& keys,
      const std::vector<NamedExpression>& outputs, TransactionContext& ctx,
      const OptimizerOptions& options = OptimizerOptions::Default());
  static StatusOr<Plan> OptimizeRelational(
      std::shared_ptr<const SelectStatement> statement, Schema output_schema,
      TransactionContext& ctx);
};

}  // namespace tinylamb

#endif  // TINYLAMB_OPTIMIZER_HPP
