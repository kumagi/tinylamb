/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_FUNCTION_CALL_EXPRESSION_HPP
#define TINYLAMB_FUNCTION_CALL_EXPRESSION_HPP

#include <algorithm>
#include <cctype>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "expression/function_registry.hpp"

namespace tinylamb {

class EvaluationContext;

// Return the complete mapped length. An empty destination measures the
// result before the stage arena reserves its payload.
[[nodiscard]] size_t WriteUnicodeCase(std::string_view value, bool upper,
                                      std::span<char> destination);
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
// Non-NULL, type-checked STRING/BYTES operands borrowed for this call.
[[nodiscard]] StatusOr<Value> ExecuteSliceBuiltin(ScalarFunctionId id,
                                                  bool bytes,
                                                  std::string_view input,
                                                  std::string_view second = {},
                                                  int64_t position = 1);

// The matched group borrows input. An absent group is SQL NULL, distinct
// from a group that matched an empty string.
[[nodiscard]] StatusOr<std::optional<std::string_view>> RegexExtractView(
    std::string_view input, bool bytes, std::string_view pattern,
    int64_t position = 1, int64_t occurrence = 1);

// The result borrows input. An omitted cutset selects whitespace, whereas
// an explicitly empty cutset preserves the entire input.
[[nodiscard]] StatusOr<std::string_view> TrimView(
    std::string_view input, bool bytes, ScalarFunctionId id,
    std::optional<std::string_view> cutset);

// The view borrows text. BYTE_SUBSTR requires BYTES, while SUBSTR and
// SUBSTRING choose byte or code point offsets from the input type.
[[nodiscard]] StatusOr<std::string_view> SubstringView(
    std::string_view text, bool bytes, ScalarFunctionId id, int64_t start,
    std::optional<int64_t> length);

// Integer DATE fields use the same checked calendar
// conversion during ordinary stage evaluation and AST replay.
[[nodiscard]] StatusOr<Value> ExecuteDatePartBuiltin(ScalarFunctionId id,
                                                     const Value& input);
// Fixed-width math stages supply one or two signed INT64, DOUBLE or NULL
// arguments in evaluation order. SAFE_DIVIDE may also return NULL on failure.
[[nodiscard]] StatusOr<Value> ExecuteMathBuiltin(ScalarFunctionId id,
                                                 std::span<const Value> args);

// An unresolved calendar part is syntax, even when qualified.
[[nodiscard]] bool IsRawDatePartTokenArg(ScalarFunctionId id, size_t arg_index,
                                         const Expression& arg);

// Typed fixed-width stages share the AST calendar and math implementations.
[[nodiscard]] StatusOr<Value> ExecuteFixedBuiltin(ScalarFunctionId id,
                                                  std::span<const Value> args);

[[nodiscard]] StatusOr<Value> ExecuteFunction(const std::string& name,
                                              const std::vector<Value>& values);
// Maximum quantile count accepted by KLL_QUANTILES.EXTRACT_* (matches
// APPROX_QUANTILES's bound).
inline constexpr int64_t kMaxKllQuantiles = 100'000;
[[nodiscard]] StatusOr<Value> TryExtractSketchQuantiles(const Value& sketch,
                                                        int64_t number);
[[nodiscard]] StatusOr<Value> ExecuteFunctionById(
    ScalarFunctionId id, const std::string& name,
    const std::vector<Value>& values, EvaluationContext* context = nullptr);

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
  FunctionCallExpression(std::string func_name, std::vector<Expression> args);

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
  [[nodiscard]] bool IsSafeForSampleEval(int max_depth) const override;

 private:
  std::string func_name_;
  ScalarFunctionId func_id_{ScalarFunctionId::kUnknown};
  std::vector<Expression> args_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_FUNCTION_CALL_EXPRESSION_HPP
