/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_IN_EXPRESSION_HPP
#define TINYLAMB_IN_EXPRESSION_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#include "expression/expression.hpp"

namespace tinylamb {

class EvaluationContext;
class QueryMemoryGrant;

// Standard-layout view exported once per stage prologue so JIT codegen lowers
// IN predicates directly without per-row TinylambProbeIn calls (E9).
struct CompiledInPhysicalView {
  enum : uint64_t {
    kFallback = 0,
    kInlineInt = 1,
    kMask64 = 2,
    kBitset = 3,
    kIntHash = 4,
    kInlineSmallStr = 5,
  };
  static constexpr size_t kMaxInlineKeys = 8;
  uint64_t kind{kFallback};
  uint64_t has_null{0};
  int64_t min_val{0};
  int64_t max_val{0};
  uint64_t mask_or_count{0};
  const uint64_t* bitset{nullptr};
  const int64_t* hash_keys{nullptr};
  const uint8_t* hash_occupied{nullptr};
  std::array<int64_t, kMaxInlineKeys> inline_keys{};
  std::array<uint8_t, kMaxInlineKeys> inline_lens{};
};
static_assert(std::is_standard_layout_v<CompiledInPhysicalView>);
static_assert(std::is_trivially_copyable_v<CompiledInPhysicalView>);
static_assert(sizeof(CompiledInPhysicalView) == 136);
static_assert(offsetof(CompiledInPhysicalView, has_null) == 8);
static_assert(offsetof(CompiledInPhysicalView, min_val) == 16);
static_assert(offsetof(CompiledInPhysicalView, max_val) == 24);
static_assert(offsetof(CompiledInPhysicalView, mask_or_count) == 32);
static_assert(offsetof(CompiledInPhysicalView, bitset) == 40);
static_assert(offsetof(CompiledInPhysicalView, hash_keys) == 48);
static_assert(offsetof(CompiledInPhysicalView, hash_occupied) == 56);
static_assert(offsetof(CompiledInPhysicalView, inline_keys) == 64);
static_assert(offsetof(CompiledInPhysicalView, inline_lens) == 128);

// CIDR 2026 "On the Vexing Difficulty of Evaluating IN Predicates"
// (Birler & Neumann):
// Precompiles constant IN lists into an adaptive O(1) lookup structure
// (bounded dense bitset for compact integer/date domains, flat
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
  // Precomputed flat view populated once when the set is constructed so JIT
  // stages can read physical tiers without copying into a per-batch alloca.
  // Holds interior pointers into `bitset`/`hash_keys`, so the set is immovable.
  CompiledInPhysicalView physical_view{};

  CompiledInConstantSet() = default;
  CompiledInConstantSet(const CompiledInConstantSet&) = delete;
  CompiledInConstantSet& operator=(const CompiledInConstantSet&) = delete;
  CompiledInConstantSet(CompiledInConstantSet&&) = delete;
  CompiledInConstantSet& operator=(CompiledInConstantSet&&) = delete;

  // A materialized subquery's grant follows the shared index. An empty
  // result declines indexing; the original values remain authoritative.
  [[nodiscard]] static std::shared_ptr<const CompiledInConstantSet>
  CompileIntegers(std::span<const Value> values,
                  QueryMemoryGrant* grant = nullptr);
  [[nodiscard]] bool ValidForSize(size_t list_size) const noexcept {
    return kind != Kind::kNone && compiled_list_size == list_size;
  }
  [[nodiscard]] int8_t ProbeInt64(int64_t v) const noexcept;
  [[nodiscard]] int8_t ProbeString(std::string_view v) const noexcept;
  void ExportPhysicalView(CompiledInPhysicalView* out) const noexcept;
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
  [[nodiscard]] bool IsSafeForSampleEval(int max_depth) const override {
    if (max_depth <= 0 || child_ == nullptr || list_.size() > 4096 ||
        !child_->IsSafeForSampleEval(max_depth - 1)) {
      return false;
    }
    for (const Expression& cand : list_) {
      if (cand == nullptr || !cand->IsSafeForSampleEval(max_depth - 1)) {
        return false;
      }
    }
    return true;
  }

  // O(1) compiled fast-path probe for pre-evaluated `test`. Returns
  // std::nullopt when the fast path is disabled, not applicable, or the probe
  // type requires mixed-domain coercion/collation checks.
  [[nodiscard]] std::optional<Value> TryFastProbe(
      const Value& test) const noexcept;
  // Stage operands have already run. A compiled list contains only constants,
  // so even a mixed-domain comparison never needs to re-evaluate the child.
  [[nodiscard]] StatusOr<Value> ProbeConstantList(const Value& test) const;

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
