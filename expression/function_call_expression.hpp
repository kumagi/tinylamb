/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_FUNCTION_CALL_EXPRESSION_HPP
#define TINYLAMB_FUNCTION_CALL_EXPRESSION_HPP

#include <algorithm>
#include <cctype>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "expression/function_registry.hpp"

namespace tinylamb {

class EvaluationContext;

std::string UnicodeUpper(std::string_view value);
std::string UnicodeLower(std::string_view value);
std::string UnicodeCaseFold(std::string_view value);
bool UnicodeContainsCombiningDiacritical(std::string_view value);
std::string UnicodeInitcap(std::string_view value, std::string_view delimiters,
                           bool has_delimiters);
std::string FormatFloatingForPrintf(double value, char specifier, int precision,
                                    bool alternate_form = false);
bool TryRoundSignedInt64(int64_t v, int64_t digits, bool truncate,
                         int64_t* out) noexcept;
std::vector<std::pair<std::string, std::string>> SplitJsonObjectMembers(
    const std::string& body);
bool JsonTextToValue(std::string_view text, Value* parsed);
[[nodiscard]] StatusOr<std::string> TryEncodeStructMemberJson(
    const Value& value);
std::string EncodeStructMemberJson(const Value& value);

class FunctionCallExpression;
[[nodiscard]] StatusOr<Value> ExecuteFunction(const std::string& name,
                                              const std::vector<Value>& values);

using ExprEvalFn = StatusOr<Value> (*)(void* ctx, const Expression& expr);

[[nodiscard]] StatusOr<Value> EvaluateTemporalIntervalFunction(
    const FunctionCallExpression& call, void* eval_ctx, ExprEvalFn eval_fn);

template <typename EvalFn>
[[nodiscard]] inline StatusOr<Value> EvaluateTemporalIntervalFunction(
    const FunctionCallExpression& call, EvalFn&& eval_fn) {
  return EvaluateTemporalIntervalFunction(
      call, &eval_fn, [](void* ctx, const Expression& expr) -> StatusOr<Value> {
        return (*static_cast<std::remove_reference_t<EvalFn>*>(ctx))(expr);
      });
}

[[nodiscard]] StatusOr<Value> TryStructSetField(const Value& json,
                                                const std::string& path,
                                                const Value& new_value);
Value StructSetField(const Value& json, const std::string& path,
                     const Value& new_value);

class FunctionCallExpression : public ExpressionBase {
 public:
  FunctionCallExpression(std::string func_name, std::vector<Expression> args)
      : func_name_(std::move(func_name)), args_(std::move(args)) {
    // ASCII-only lowering: std::tolower follows the global C locale, so a
    // non-C locale could mangle built-in function names (e.g. Turkish 'I').
    std::ranges::transform(func_name_, func_name_.begin(), [](char c) {
      return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
    });
    func_id_ = LookupScalarFunctionId(func_name_);
  }

  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override;
  [[nodiscard]] Value Evaluate(const Row* left, const Schema& left_schema,
                               const Row* right,
                               const Schema& right_schema) const override;
  // Stage 3 of the A1 migration: arguments resolve through the abstract
  // EvaluationContext.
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
  [[nodiscard]] tinylamb::Type ResultType(const Schema& schema) const override;
  [[nodiscard]] tinylamb::Type ResultType(const Schema& left,
                                          const Schema& right) const override;
  [[nodiscard]] StatusOr<TypeTag> CoalesceType(
      const Schema& schema, const Schema* right = nullptr) const;
  Status Validate(EvaluationContext& context,
                  const Schema& schema) const override;
  [[nodiscard]] const std::string& FuncName() const { return func_name_; }
  [[nodiscard]] ScalarFunctionId FuncId() const noexcept { return func_id_; }
  [[nodiscard]] const std::vector<Expression>& Args() const { return args_; }
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o) const override;
  [[nodiscard]] TypeTag NodeKind() const override {
    return TypeTag::kFunctionCallExp;
  }
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override;

 private:
  std::string func_name_;
  ScalarFunctionId func_id_{ScalarFunctionId::kUnknown};
  std::vector<Expression> args_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_FUNCTION_CALL_EXPRESSION_HPP
