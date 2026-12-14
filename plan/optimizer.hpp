/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
  // Access-path hint applied to the root physical properties.
  cascades::AccessMethod access_method{cascades::AccessMethod::kAny};
  // Diagnostics: log the explored memo and the chosen plan.
  bool dump_memo{false};
  // Exploration budget: maximum logical rule applications during Explore
  // (0 = unlimited, still guarded by the worklist step cap). Exhaustion
  // degrades gracefully: Explore stops adding alternatives and Optimize
  // returns the best plan found so far.
  size_t search_step_budget{0};
  // Deterministic per-operator memory budget B_op (0 = derive from
  // ProcessMemoryBudget / QueryMemoryCoordinator).
  size_t operator_memory_budget_bytes{0};
  // When false (e.g. EXPLAIN without ANALYZE), disables snapshot full-table
  // probe scans during join elimination / TopN 1:1 proofs.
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
  static StatusOr<Plan> Optimize(const QueryData& query,
                                 TransactionContext& ctx,
                                 const OptimizerOptions& options);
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
