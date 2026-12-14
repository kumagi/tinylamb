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
// Comparison-oriented full case folding (NORMALIZE_AND_CASEFOLD): diverges
// from lowercase for the sharp-s/final-sigma/micro-sign/ligature entries and
// falls back to lowercase everywhere else.
std::string UnicodeCaseFold(std::string_view value);
// True when `value` contains a combining diacritical mark (U+0300..U+036F),
// i.e. text that NFC/NFKC would have to compose.  NORMALIZE uses it to
// reject decomposed input instead of returning silently mis-normalized text.
bool UnicodeContainsCombiningDiacritical(std::string_view value);
std::string UnicodeInitcap(std::string_view value, std::string_view delimiters,
                           bool has_delimiters);
std::string FormatFloatingForPrintf(double value, char specifier, int precision,
                                    bool alternate_form = false);

// Splits a JSON object body into top-level key / raw-value-text pairs.
std::vector<std::pair<std::string, std::string>> SplitJsonObjectMembers(
    const std::string& body);

// Parses one JSON scalar/object/array token into a Value.
bool JsonTextToValue(std::string_view text, Value* parsed);

// Encodes an evaluated value as struct-member JSON text (strings quoted and
// escaped, numbers bare, nested objects/arrays embedded verbatim).
[[nodiscard]] StatusOr<std::string> TryEncodeStructMemberJson(
    const Value& value);
// EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
std::string EncodeStructMemberJson(const Value& value);

// Builtin dispatch over already-evaluated arguments. AST evaluation is the
// semantic reference; plan-layer constant folds and delegated builtins in the
// executor's detail evaluator call here, though executor/detail still keeps
// separate copies of several builtins (e.g. FormatTimeZoneOffset,
// __struct_set, safe_add/safe_subtract/safe_multiply, timezone shifts) that
// must be kept in sync manually.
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

// Sets a (possibly dotted) field on a struct-typed JSON text value and
// returns the rewritten JSON. Missing intermediates are created; a NULL base
// stays NULL.
[[nodiscard]] StatusOr<Value> TryStructSetField(const Value& json,
                                                const std::string& path,
                                                const Value& new_value);
// EXC-SHIM: deprecated throwing wrapper (common/exc_shim.hpp).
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
