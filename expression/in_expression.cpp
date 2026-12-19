/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "expression/in_expression.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <ostream>
#include <string>
#include <typeinfo>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/hash.hpp"
#include "common/platform/process.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

constexpr size_t kFastInMinListSize = 4;
constexpr uint64_t kMaxDenseBitsetSpan = 65535ULL;
constexpr size_t kMaxBitsetSparsityFactor = 64;

struct FastInToggleState {
  std::atomic<bool> disabled{platform::EnvTruthy("TINYLAMB_DISABLE_FAST_IN")};
  std::atomic<uint64_t> env_gen{platform::EnvGeneration()};
};

FastInToggleState& FastInState() noexcept {
  static FastInToggleState state;
  return state;
}

bool IsFastInCandidate(const Value& val) noexcept {
  if (val.Collation() != 0) {
    return false;
  }
  if (val.type == ValueType::kInt64) {
    return !val.IsUnsigned();
  }
  if (val.type == ValueType::kDate) {
    return true;
  }
  return val.type == ValueType::kVarChar && !val.IsInterval() && !val.IsJson();
}

std::shared_ptr<const CompiledInConstantSet> CompileIntegerKeys(
    std::shared_ptr<CompiledInConstantSet> out,
    std::span<const int64_t> int_vals) {
  const auto [mn_it, mx_it] = std::ranges::minmax_element(int_vals);
  const int64_t mn = *mn_it;
  const int64_t mx = *mx_it;
  out->min_val = mn;
  out->max_val = mx;
  const uint64_t span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
  if (span <= kMaxDenseBitsetSpan &&
      span <= int_vals.size() * kMaxBitsetSparsityFactor) {
    out->kind = CompiledInConstantSet::Kind::kIntBitset;
    out->bitset.assign((span >> 6U) + 1U, 0ULL);
    for (const int64_t v : int_vals) {
      const uint64_t off = static_cast<uint64_t>(v) - static_cast<uint64_t>(mn);
      out->bitset[off >> 6U] |= uint64_t{1} << (off & 63U);
    }
    return out;
  }
  out->kind = CompiledInConstantSet::Kind::kIntHash;
  size_t cap = 8;
  while (cap < int_vals.size() * 2U && cap < (size_t{1} << 29U)) {
    cap <<= 1U;
  }
  out->hash_keys.assign(cap, 0);
  out->hash_occupied.assign(cap, 0);
  out->hash_mask = cap - 1U;
  for (const int64_t v : int_vals) {
    size_t idx =
        static_cast<size_t>(Fmix64(static_cast<uint64_t>(v))) & out->hash_mask;
    while (out->hash_occupied[idx] != 0 && out->hash_keys[idx] != v) {
      idx = (idx + 1U) & out->hash_mask;
    }
    out->hash_keys[idx] = v;
    out->hash_occupied[idx] = 1;
  }
  return out;
}

std::shared_ptr<const CompiledInConstantSet> CompileConstantSet(
    const std::vector<Expression>& list) {
  auto out = std::make_shared<CompiledInConstantSet>();
  if (list.size() < kFastInMinListSize) {
    return out;
  }
  bool has_null = false;
  ValueType domain = ValueType::kNull;
  std::vector<int64_t> int_vals;
  std::vector<std::string_view> str_vals;
  for (const Expression& item : list) {
    if (!item) {
      return {};
    }
    const ExpressionBase& node_ref = *item;
    if (typeid(node_ref) != typeid(ConstantValue)) {
      return {};
    }
    const Value& val = item->AsConstantValue().GetValue();
    if (val.IsNull()) {
      has_null = true;
      continue;
    }
    if (!IsFastInCandidate(val)) {
      return {};
    }
    if (domain == ValueType::kNull) {
      domain = val.type;
      if (domain == ValueType::kVarChar) {
        str_vals.reserve(list.size());
      } else {
        int_vals.reserve(list.size());
      }
    } else if (val.type != domain) {
      return {};
    }
    if (domain == ValueType::kVarChar) {
      str_vals.emplace_back(val.value.varchar_value);
    } else {
      int_vals.push_back(val.value.int_value);
    }
  }
  if (domain == ValueType::kNull) {
    return {};
  }
  out->domain_type = domain;
  out->has_null = has_null;
  out->compiled_list_size = list.size();
  if (domain == ValueType::kVarChar) {
    out->kind = CompiledInConstantSet::Kind::kStringHash;
    out->string_set.reserve(str_vals.size());
    for (const std::string_view sv : str_vals) {
      out->string_set.emplace(sv);
    }
    return out;
  }
  return CompileIntegerKeys(std::move(out), int_vals);
}

template <typename... Extra>
void ResolveInComparisonOperands(const ExpressionBase& child,
                                 const ExpressionBase& item, Value* test_value,
                                 Value* candidate, const Row& /*row*/,
                                 const Schema& schema,
                                 const Extra&... /*ctx*/) {
  ResolveComparisonOperandCollations(&child, &item, schema, test_value,
                                     candidate);
}

void ResolveInComparisonOperands(const ExpressionBase& child,
                                 const ExpressionBase& item, Value* test_value,
                                 Value* candidate, const Row* left_row,
                                 const Schema& left_schema,
                                 const Row* right_row,
                                 const Schema& right_schema) {
  ResolveComparisonOperandCollations(&child, &item, left_row != nullptr,
                                     left_schema, right_row != nullptr,
                                     right_schema, test_value, candidate);
}

template <typename... Args>
StatusOr<Value> TryMembership(const InExpression& self, Args&&... args) {
  if (!self.child_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "IN expression has null child");
  }
  ASSIGN_OR_RETURN(Value, child_value, self.child_->TryEvaluate(args...));
  if (std::optional<Value> fast = self.TryFastProbe(child_value);
      fast.has_value()) {
    return std::move(*fast);
  }
  // Empty IN is FALSE even for NULL; otherwise evaluate left-to-right and stop
  // on the first TRUE match so later errors/conflicts remain suppressed.
  bool saw_null = !self.list_.empty() && child_value.IsNull();
  for (const auto& item : self.list_) {
    if (!item) {
      return StatusError(StatusCode::kInvalidArgument,
                         "IN expression has null candidate");
    }
    ASSIGN_OR_RETURN(Value, candidate, item->TryEvaluate(args...));
    if (candidate.IsNull()) {
      saw_null = true;
      continue;
    }
    if (child_value.IsNull()) {
      continue;
    }
    const Value* test_ptr = &child_value;
    Value overridden_child;
    if (HaveConflictingCollations(child_value, candidate)) {
      overridden_child = child_value;
      ResolveInComparisonOperands(*self.child_, *item, &overridden_child,
                                  &candidate, args...);
      if (HaveConflictingCollations(overridden_child, candidate)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Collation conflict between the IN operands");
      }
      test_ptr = &overridden_child;
    }
    ASSIGN_OR_RETURN(
        Value, match,
        TryEvaluateBinary(BinaryOperation::kEquals, *test_ptr, candidate));
    if (match.IsNull()) {
      saw_null = true;
    } else if (match.Truthy()) {
      return Value(true);
    }
  }
  return saw_null ? Value() : Value(false);
}
}  // namespace

std::shared_ptr<const CompiledInConstantSet>
CompiledInConstantSet::CompileIntegers(std::span<const Value> values) {
  if (values.size() < kFastInMinListSize || values.size() > (size_t{1} << 28U))
    return {};
  std::vector<int64_t> keys;
  keys.reserve(values.size());
  for (const Value& v : values) {
    if (v.IsNull()) continue;
    if (v.type != ValueType::kInt64 || !IsFastInCandidate(v)) return {};
    keys.push_back(v.value.int_value);
  }
  if (keys.empty()) return {};
  auto out = std::make_shared<CompiledInConstantSet>();
  out->domain_type = ValueType::kInt64;
  out->compiled_list_size = values.size();
  out->has_null = keys.size() != values.size();
  return CompileIntegerKeys(std::move(out), keys);
}

int8_t CompiledInConstantSet::ProbeInt64(int64_t v) const noexcept {
  if (v < min_val || v > max_val) {
    return has_null ? -1 : 0;
  }
  if (kind == Kind::kIntBitset) {
    const uint64_t off =
        static_cast<uint64_t>(v) - static_cast<uint64_t>(min_val);
    return static_cast<int8_t>(((bitset[off >> 6U] >> (off & 63U)) & 1ULL) !=
                                       0ULL
                                   ? 1
                                   : (has_null ? -1 : 0));
  }
  size_t idx =
      static_cast<size_t>(Fmix64(static_cast<uint64_t>(v))) & hash_mask;
  while (hash_occupied[idx] != 0) {
    if (hash_keys[idx] == v) {
      return 1;
    }
    idx = (idx + 1U) & hash_mask;
  }
  return has_null ? -1 : 0;
}

StatusOr<Value> CompiledInConstantSet::LinearFallbackForIntSet(
    const Value& test) const {
  if (test.IsNull()) {
    return Value();
  }
  bool saw_null = has_null;
  auto test_item = [&](int64_t item) -> StatusOr<bool> {
    const Value rhs = domain_type == ValueType::kDate
                          ? Value::DateFromDays(item)
                          : Value(item);
    ASSIGN_OR_RETURN(Value, eq,
                     TryEvaluateBinary(BinaryOperation::kEquals, test, rhs));
    if (eq.IsNull()) {
      saw_null = true;
      return false;
    }
    return eq.Truthy();
  };
  if (kind == Kind::kIntBitset) {
    for (size_t w = 0; w < bitset.size(); ++w) {
      uint64_t word = bitset[w];
      while (word != 0) {
        const auto bit = static_cast<unsigned>(std::countr_zero(word));
        word &= word - 1;
        const uint64_t off = (static_cast<uint64_t>(w) << 6U) + bit;
        const auto item =
            static_cast<int64_t>(static_cast<uint64_t>(min_val) + off);
        ASSIGN_OR_RETURN(bool, matched, test_item(item));
        if (matched) {
          return Value(true);
        }
      }
    }
  } else if (kind == Kind::kIntHash) {
    for (size_t i = 0; i < hash_keys.size(); ++i) {
      if (hash_occupied[i] == 0) {
        continue;
      }
      ASSIGN_OR_RETURN(bool, matched, test_item(hash_keys[i]));
      if (matched) {
        return Value(true);
      }
    }
  }
  return saw_null ? Value() : Value(false);
}

size_t CompiledInConstantSet::EstimatedBytes() const noexcept {
  size_t total = sizeof(*this) + (bitset.capacity() * sizeof(uint64_t)) +
                 (hash_keys.capacity() * sizeof(int64_t)) +
                 hash_occupied.capacity() +
                 (string_set.bucket_count() * sizeof(void*));
  for (const std::string& s : string_set) {
    total += sizeof(std::string) + s.capacity() + 16;
  }
  return total;
}

std::optional<Value> CompiledInConstantSet::Probe(
    const Value& test) const noexcept {
  if (kind == Kind::kNone) {
    return std::nullopt;
  }
  if (test.IsNull()) {
    return Value();
  }
  if (test.type != domain_type || !IsFastInCandidate(test)) {
    return std::nullopt;
  }
  if (kind == Kind::kIntBitset || kind == Kind::kIntHash) {
    const int8_t hit = ProbeInt64(test.value.int_value);
    return hit < 0 ? Value() : Value(hit != 0);
  }
  if (kind == Kind::kStringHash) {
    if (string_set.contains(std::string_view(test.value.varchar_value))) {
      return Value(true);
    }
    return has_null ? Value() : Value(false);
  }
  return std::nullopt;
}

InExpression::InExpression(Expression child, std::vector<Expression> list)
    : child_(std::move(child)),
      list_(std::move(list)),
      compiled_(CompileConstantSet(list_)) {}

bool InExpression::FastInDisabled() noexcept {
  FastInToggleState& state = FastInState();
  const uint64_t cur_gen = platform::EnvGeneration();
  if (state.env_gen.load(std::memory_order_acquire) != cur_gen) {
    const bool env_disabled = platform::EnvTruthy("TINYLAMB_DISABLE_FAST_IN");
    state.disabled.store(env_disabled, std::memory_order_release);
    state.env_gen.store(cur_gen, std::memory_order_release);
  }
  return state.disabled.load(std::memory_order_acquire);
}

std::optional<Value> InExpression::TryFastProbe(
    const Value& test) const noexcept {
  if (FastInDisabled() || !compiled_ ||
      !compiled_->ValidForSize(list_.size())) {
    return std::nullopt;
  }
  return compiled_->Probe(test);
}

void InExpression::SetFastInDisabledForTest(bool disabled) noexcept {
  FastInToggleState& state = FastInState();
  state.env_gen.store(platform::EnvGeneration(), std::memory_order_release);
  state.disabled.store(disabled, std::memory_order_release);
}

std::unordered_set<ColumnName> InExpression::TouchedColumns() const {
  std::unordered_set<ColumnName> result;
  // Guard against null children on hand-built or rewrite-damaged trees.
  if (child_) {
    result = child_->TouchedColumns();
  }
  for (const auto& item : list_) {
    if (item) {
      result.merge(item->TouchedColumns());
    }
  }
  return result;
}

StatusOr<Value> InExpression::TryEvaluate(const Row& row,
                                          const Schema& schema) const {
  return TryMembership(*this, row, schema);
}

StatusOr<Value> InExpression::TryEvaluate(const Row* left,
                                          const Schema& left_schema,
                                          const Row* right,
                                          const Schema& right_schema) const {
  return TryMembership(*this, left, left_schema, right, right_schema);
}

StatusOr<Value> InExpression::TryEvaluate(const Row& row, const Schema& schema,
                                          EvaluationContext& context) const {
  return TryMembership(*this, row, schema, context);
}

// EXC-SHIM: deprecated throwing wrappers (common/exc_shim.hpp).
Value InExpression::Evaluate(const Row& row, const Schema& schema) const {
  return ExcShimUnwrap(TryEvaluate(row, schema), "InExpression::Evaluate");
}

Value InExpression::Evaluate(const Row* left, const Schema& left_schema,
                             const Row* right,
                             const Schema& right_schema) const {
  return ExcShimUnwrap(TryEvaluate(left, left_schema, right, right_schema),
                       "InExpression::Evaluate");
}

Value InExpression::Evaluate(const Row& row, const Schema& schema,
                             EvaluationContext& context) const {
  return ExcShimUnwrap(TryEvaluate(row, schema, context),
                       "InExpression::Evaluate");
}

std::string InExpression::ToString() const {
  std::string result =
      (child_ ? child_->ToString() : std::string("<null>")) + " IN (";
  for (size_t i = 0; i < list_.size(); ++i) {
    result += list_[i] ? list_[i]->ToString() : std::string("<null>");
    if (i < list_.size() - 1) {
      result += ", ";
    }
  }
  result += ")";
  return result;
}

void InExpression::Dump(std::ostream& o) const { o << ToString(); }

}  // namespace tinylamb
