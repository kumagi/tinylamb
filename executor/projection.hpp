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

#ifndef TINYLAMB_PROJECTION_HPP
#define TINYLAMB_PROJECTION_HPP

#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "executor_base.hpp"
#include "expression/bytecode.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "type/schema.hpp"

namespace tinylamb {

class Projection : public ExecutorBase {
 public:
  Projection(std::vector<NamedExpression> expressions, Schema input_schema,
             Executor src,
             size_t jit_threshold_rows = JitDefaultThresholdRows());
  Projection(const Projection&) = delete;
  Projection(Projection&&) = delete;
  Projection& operator=(const Projection&) = delete;
  Projection& operator=(Projection&&) = delete;
  ~Projection() override = default;

  size_t ProjectChunk(const DataChunk& input, DataChunk* destination);
  size_t NextBatch(DataChunk* destination,
                   size_t max_rows = kDefaultVectorSize) override;
  void Dump(std::ostream& o, int indent) const override;
  void DumpHeader(std::ostream& o, int indent,
                  bool leading_indent = false) const;
  [[nodiscard]] size_t JitBatches() const { return jit_batches_; }
  [[nodiscard]] const std::vector<size_t>& CseUseCounts() const {
    return cse_use_counts_;
  }
  struct Int64Affine {
    uint16_t column{0};
    int64_t multiplier{1};
    int64_t addend{0};
  };
  [[nodiscard]] static std::optional<Int64Affine> ResolveInt64Affine(
      const Expression& expression, const Schema& input_schema);

 private:
  std::vector<NamedExpression> expressions_;
  std::vector<size_t> direct_columns_;
  std::vector<uint32_t> direct_selection_;
  // Repeated scalar subexpressions are evaluated into hidden batch columns
  // and the visible expressions refer to those columns.  This keeps CSE
  // batch-local (and therefore safe across volatile/query expressions) while
  // avoiding an additional materialized relation.
  std::vector<Expression> cse_expressions_;
  std::vector<std::string> cse_names_;
  std::vector<size_t> cse_use_counts_;
  Schema augmented_schema_;
  Schema input_schema_;
  Executor src_;
  DataChunk input_batch_;
  DataChunk cse_input_batch_;
  std::vector<std::optional<BytecodeProgram>> cse_bytecodes_;
  std::vector<std::optional<BytecodeProgram>> bytecodes_;
  struct JitProjectionState {
    bool eligible{false};
    bool branchless_eligible{false};
    bool attempted{false};
    uint16_t column{0};
    int64_t multiplier{1};
    int64_t addend{0};
    size_t rows_seen{0};
    std::optional<JitInt64Kernels> kernel;
    std::optional<JitBranchlessProgram> branchless;
  };
  std::vector<JitProjectionState> jit_states_;
  std::vector<int64_t> jit_out_values_;
  std::vector<uint8_t> jit_out_nulls_;
  std::vector<std::vector<uint8_t>> jit_null_scratch_;
  std::vector<JitColumnInput> jit_col_inputs_;
  size_t jit_threshold_rows_;
  size_t jit_early_promotion_rows_;
  size_t jit_batches_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PROJECTION_HPP
