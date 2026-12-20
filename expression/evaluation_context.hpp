/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EVALUATION_CONTEXT_HPP
#define TINYLAMB_EVALUATION_CONTEXT_HPP

#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/status_or.hpp"
#include "type/value.hpp"

namespace tinylamb {

// SQL error handlers cannot recover from cancellation or exhausted resources.
[[nodiscard]] inline bool MustAbortEvaluation(const Status& status) {
  const auto code = status.GetCode();
  return code == Status::kQueryCanceled ||
         code == Status::kMemoryLimitExceeded || code == Status::kTooBigData ||
         code == Status::kNoSpace;
}

class AggregateExpression;
struct Row;
class Schema;
class SelectStatement;

// Prepared aggregation results; keep synced with
// executor/detail/expression_eval.hpp.
using AggregateResultMap =
    std::unordered_map<const AggregateExpression*, Value>;

// Abstract boundary isolating expression evaluation from query/database layers.
class EvaluationContext {
 public:
  EvaluationContext() = default;
  EvaluationContext(const EvaluationContext&) = delete;
  EvaluationContext& operator=(const EvaluationContext&) = delete;
  EvaluationContext(EvaluationContext&&) = delete;
  EvaluationContext& operator=(EvaluationContext&&) = delete;
  virtual ~EvaluationContext() = default;

  [[nodiscard]] virtual StatusOr<std::vector<Value>> RunSubquery(
      const SelectStatement& statement, const Row* outer_row) = 0;

  struct SubqueryResult {
    std::vector<Value> values;
    std::string element_type_hint;
    size_t column_count{1};
  };
  [[nodiscard]] virtual std::string SubqueryElementTypeHint(
      const SelectStatement& /*statement*/) {
    return {};
  }

  [[nodiscard]] virtual StatusOr<SubqueryResult> RunSubqueryDetailed(
      const SelectStatement& statement, const Row* outer_row) {
    StatusOr<std::vector<Value>> values = RunSubquery(statement, outer_row);
    if (!values.HasValue()) {
      return values.GetStatus();
    }
    return SubqueryResult{
        .values = values.MoveValue(),
        .element_type_hint = SubqueryElementTypeHint(statement)};
  }

  [[nodiscard]] virtual StatusOr<SubqueryResult> RunSubqueryWithSchema(
      const SelectStatement& statement, const Row* outer_row,
      const Schema* /*outer_schema*/) {
    return RunSubqueryDetailed(statement, outer_row);
  }

  // An engaged SQL NULL is distinct from a cache miss. The caller still
  // owns negation and evaluates the probe before consulting this cache.
  [[nodiscard]] virtual std::optional<Value> ProbeCachedIn(
      const SelectStatement&, const Row&, const Schema&, const Value&) {
    return std::nullopt;
  }

  [[nodiscard]] virtual const AggregateResultMap* CurrentAggregates() const = 0;
  [[nodiscard]] virtual Status GetOrAddFunction(std::string_view function_name,
                                                int argument_count) = 0;
};

inline EvaluationContext*& ActiveThreadEvaluationContextSlot() noexcept {
  thread_local EvaluationContext* active = nullptr;
  return active;
}

inline EvaluationContext* ActiveThreadEvaluationContext() noexcept {
  return ActiveThreadEvaluationContextSlot();
}

class ScopedThreadEvaluationContext {
 public:
  explicit ScopedThreadEvaluationContext(EvaluationContext* ctx) noexcept
      : prev_(ActiveThreadEvaluationContextSlot()) {
    ActiveThreadEvaluationContextSlot() = ctx;
  }
  ScopedThreadEvaluationContext(const ScopedThreadEvaluationContext&) = delete;
  ScopedThreadEvaluationContext& operator=(
      const ScopedThreadEvaluationContext&) = delete;
  ScopedThreadEvaluationContext(ScopedThreadEvaluationContext&&) = delete;
  ScopedThreadEvaluationContext& operator=(ScopedThreadEvaluationContext&&) =
      delete;
  ~ScopedThreadEvaluationContext() noexcept {
    ActiveThreadEvaluationContextSlot() = prev_;
  }

 private:
  EvaluationContext* prev_{nullptr};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EVALUATION_CONTEXT_HPP
