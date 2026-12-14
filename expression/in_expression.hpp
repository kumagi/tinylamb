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

#ifndef TINYLAMB_IN_EXPRESSION_HPP
#define TINYLAMB_IN_EXPRESSION_HPP

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "expression/expression.hpp"

namespace tinylamb {

class EvaluationContext;

// CIDR 2026 "On the Vexing Difficulty of Evaluating IN Predicates"
// (Birler & Neumann):
// Precompiles constant IN lists into an adaptive O(1) lookup structure
// (L1-resident dense bitset for compact integer/date domains, flat
// open-addressed hash table with min/max range guard for sparse integer/date
// domains, or transparent string hash set for default-collation strings),
// while preserving exact SQL three-valued NULL and short-circuit semantics.
struct CompiledInConstantSet {
  enum class Kind : uint8_t {
    kNone = 0,
    kIntBitset = 1,
    kIntHash = 2,
    kStringHash = 3,
  };

  struct TransparentStringHash {
    using is_transparent = void;
    [[nodiscard]] size_t operator()(std::string_view sv) const noexcept {
      return std::hash<std::string_view>{}(sv);
    }
  };
  struct TransparentStringEqual {
    using is_transparent = void;
    [[nodiscard]] bool operator()(std::string_view a,
                                  std::string_view b) const noexcept {
      return a == b;
    }
  };

  Kind kind{Kind::kNone};
  ValueType domain_type{ValueType::kNull};
  bool has_null{false};
  size_t compiled_list_size{0};
  int64_t min_val{0};
  int64_t max_val{0};
  std::vector<uint64_t> bitset;
  std::vector<int64_t> hash_keys;
  std::vector<uint8_t> hash_occupied;
  size_t hash_mask{0};
  std::unordered_set<std::string, TransparentStringHash, TransparentStringEqual>
      string_set;

  [[nodiscard]] bool ValidForSize(size_t list_size) const noexcept {
    return kind != Kind::kNone && compiled_list_size == list_size;
  }
  [[nodiscard]] int8_t ProbeInt64(int64_t v) const noexcept;
  [[nodiscard]] StatusOr<Value> LinearFallbackForIntSet(
      const Value& test) const;
  [[nodiscard]] size_t EstimatedBytes() const noexcept;
  [[nodiscard]] std::optional<Value> Probe(const Value& test) const noexcept;
};

class InExpression : public ExpressionBase {
 public:
  InExpression(Expression child, std::vector<Expression> list);
  [[nodiscard]] TypeTag NodeKind() const override { return TypeTag::kInExp; }
  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override;
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override;
  // Stage 2 of the A1 migration: threads EvaluationContext down to the test
  // value and list items.
  [[nodiscard]] Value Evaluate(const Row& row, const Schema& schema,
                               EvaluationContext& context) const override;
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema) const override;
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row* left, const Schema& left_schema, const Row* right,
      const Schema& right_schema) const override;
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema,
      EvaluationContext& context) const override;
  [[nodiscard]] tinylamb::Type ResultType(
      const Schema& /*unused*/) const override {
    return {TypeTag::kBigInt};
  }
  [[nodiscard]] tinylamb::Type ResultType(
      const Schema& /*unused*/, const Schema& /*unused*/) const override {
    return {TypeTag::kBigInt};
  }
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o) const override;
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override;

  // O(1) compiled fast-path probe for pre-evaluated `test`. Returns
  // std::nullopt when the fast path is disabled, not applicable, or the probe
  // type requires mixed-domain coercion/collation checks.
  [[nodiscard]] std::optional<Value> TryFastProbe(
      const Value& test) const noexcept;

  [[nodiscard]] const std::vector<Expression>& List() const noexcept {
    return list_;
  }
  [[nodiscard]] const std::shared_ptr<const CompiledInConstantSet>&
  CompiledSetPtr() const noexcept {
    return compiled_;
  }

  // Test/benchmark toggle (also honors truthy TINYLAMB_DISABLE_FAST_IN).
  [[nodiscard]] static bool FastInDisabled() noexcept;
  static void SetFastInDisabledForTest(bool disabled) noexcept;

  Expression child_;
  std::vector<Expression> list_;

 private:
  std::shared_ptr<const CompiledInConstantSet> compiled_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_IN_EXPRESSION_HPP
