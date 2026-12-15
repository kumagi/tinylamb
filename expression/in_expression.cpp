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

#include "expression/in_expression.hpp"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <new>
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

std::shared_ptr<const CompiledInConstantSet> CompileConstantSet(
    const std::vector<Expression>& list) {
  auto out = std::make_shared<CompiledInConstantSet>();
  if (list.size() < kFastInMinListSize) {
    return out;
  }

  bool has_null = false;
  bool seen_non_null = false;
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
    if (!seen_non_null) {
      if ((val.type == ValueType::kInt64 && !val.IsUnsigned() &&
           val.Collation() == 0) ||
          (val.type == ValueType::kDate && val.Collation() == 0)) {
        domain = val.type;
        int_vals.reserve(list.size());
      } else if (val.type == ValueType::kVarChar && val.Collation() == 0 &&
                 !val.IsInterval() && !val.IsJson()) {
        domain = ValueType::kVarChar;
        str_vals.reserve(list.size());
      } else {
        return {};
      }
      seen_non_null = true;
    }
    if (domain == ValueType::kInt64) {
      if (val.type != ValueType::kInt64 || val.IsUnsigned() ||
          val.Collation() != 0) {
        return {};
      }
      int_vals.push_back(val.value.int_value);
    } else if (domain == ValueType::kDate) {
      if (val.type != ValueType::kDate || val.Collation() != 0) {
        return {};
      }
      int_vals.push_back(val.value.int_value);
    } else {
      if (val.type != ValueType::kVarChar || val.Collation() != 0 ||
          val.IsInterval() || val.IsJson()) {
        return {};
      }
      str_vals.emplace_back(val.value.varchar_value);
    }
  }

  if (!seen_non_null) {
    return {};
  }

  out->domain_type = domain;
  out->has_null = has_null;
  out->compiled_list_size = list.size();

  if (domain == ValueType::kInt64 || domain == ValueType::kDate) {
    int64_t mn = int_vals[0];
    int64_t mx = int_vals[0];
    for (const int64_t v : int_vals) {
      mn = std::min(mn, v);
      mx = std::max(mx, v);
    }
    out->min_val = mn;
    out->max_val = mx;
    const uint64_t span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
    if (span <= kMaxDenseBitsetSpan &&
        span <= int_vals.size() * kMaxBitsetSparsityFactor) {
      out->kind = CompiledInConstantSet::Kind::kIntBitset;
      out->bitset.assign((span >> 6U) + 1U, 0ULL);
      for (const int64_t v : int_vals) {
        const uint64_t off =
            static_cast<uint64_t>(v) - static_cast<uint64_t>(mn);
        out->bitset[off >> 6U] |= uint64_t{1} << (off & 63U);
      }
    } else {
      out->kind = CompiledInConstantSet::Kind::kIntHash;
      size_t cap = 8;
      while (cap < int_vals.size() * 2U && cap < (size_t{1} << 29U)) {
        cap <<= 1U;
      }
      out->hash_keys.assign(cap, 0);
      out->hash_occupied.assign(cap, 0);
      out->hash_mask = cap - 1U;
      for (const int64_t v : int_vals) {
        size_t idx = static_cast<size_t>(Fmix64(static_cast<uint64_t>(v))) &
                     out->hash_mask;
        while (out->hash_occupied[idx] != 0) {
          if (out->hash_keys[idx] == v) {
            break;
          }
          idx = (idx + 1U) & out->hash_mask;
        }
        out->hash_keys[idx] = v;
        out->hash_occupied[idx] = 1;
      }
    }
  } else {
    out->kind = CompiledInConstantSet::Kind::kStringHash;
    out->string_set.reserve(str_vals.size());
    for (const std::string_view sv : str_vals) {
      out->string_set.emplace(sv);
    }
  }

  return out;
}

void ResolveInComparisonOperands(const ExpressionBase& child,
                                 const ExpressionBase& item, const Row& /*row*/,
                                 const Schema& schema, Value* test_value,
                                 Value* candidate) {
  ResolveComparisonOperandCollations(&child, &item, schema, test_value,
                                     candidate);
}

void ResolveInComparisonOperands(const ExpressionBase& child,
                                 const ExpressionBase& item, const Row& /*row*/,
                                 const Schema& schema,
                                 EvaluationContext& /*context*/,
                                 Value* test_value, Value* candidate) {
  ResolveComparisonOperandCollations(&child, &item, schema, test_value,
                                     candidate);
}

void ResolveInComparisonOperands(const ExpressionBase& child,
                                 const ExpressionBase& item,
                                 const Row* left_row, const Schema& left_schema,
                                 const Row* right_row,
                                 const Schema& right_schema, Value* test_value,
                                 Value* candidate) {
  ResolveComparisonOperandCollations(&child, &item, left_row != nullptr,
                                     left_schema, right_row != nullptr,
                                     right_schema, test_value, candidate);
}

template <typename... Args>
StatusOr<Value> TryMembership(const ExpressionBase& child,
                              const std::vector<Expression>& list,
                              const InExpression& self, Args&&... args) {
  ASSIGN_OR_RETURN(Value, child_value, child.TryEvaluate(args...));
  if (std::optional<Value> fast = self.TryFastProbe(child_value);
      fast.has_value()) {
    return std::move(*fast);
  }
  // IN is an existential comparison: an empty candidate set has no TRUE
  // or UNKNOWN comparison, so membership is FALSE even for a NULL probe.
  // This also matches IN over an empty subquery (and NOT IN becomes TRUE).
  bool saw_null = !list.empty() && child_value.IsNull();
  // Candidates are tried in order and the first match wins: once a match is
  // found, later candidates are never evaluated, so an error or collation
  // conflict in them is not raised (`-1 IN (-1, 1/0)` is TRUE), matching the
  // bytecode/rewrite paths the differential audits pin. Without a match,
  // every candidate is evaluated and its errors propagate normally.
  for (const auto& item : list) {
    if (!item) {
      return StatusError(StatusCode::kInvalidArgument,
                         "IN expression has null candidate");
    }
    ASSIGN_OR_RETURN(Value, candidate, item->TryEvaluate(args...));
    const Value* test_ptr = &child_value;
    Value overridden_child;
    if (!child_value.IsNull() && !candidate.IsNull() &&
        HaveConflictingCollations(child_value, candidate)) {
      overridden_child = child_value;
      ResolveInComparisonOperands(child, *item, args..., &overridden_child,
                                  &candidate);
      test_ptr = &overridden_child;
    }
    if (!test_ptr->IsNull() && !candidate.IsNull() &&
        HaveConflictingCollations(*test_ptr, candidate)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Collation conflict between the IN operands");
    }
    saw_null |= candidate.IsNull();
    if (!test_ptr->IsNull() && !candidate.IsNull()) {
      ASSIGN_OR_RETURN(
          Value, match,
          TryEvaluateBinary(BinaryOperation::kEquals, *test_ptr, candidate));
      if (match.IsNull()) {
        saw_null = true;
      } else if (match.Truthy()) {
        return Value(true);
      }
    }
  }
  return saw_null ? Value() : Value(false);
}
}  // namespace

int8_t CompiledInConstantSet::ProbeInt64(int64_t v) const noexcept {
  if (v < min_val || v > max_val) {
    return has_null ? -1 : 0;
  }
  if (kind == Kind::kIntBitset) {
    const uint64_t off =
        static_cast<uint64_t>(v) - static_cast<uint64_t>(min_val);
    const bool hit = ((bitset[off >> 6U] >> (off & 63U)) & 1ULL) != 0ULL;
    if (hit) {
      return 1;
    }
    return has_null ? -1 : 0;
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
        const unsigned bit = static_cast<unsigned>(std::countr_zero(word));
        word &= word - 1;
        const uint64_t off = (static_cast<uint64_t>(w) << 6U) + bit;
        const int64_t item =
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
  if (kind == Kind::kIntBitset || kind == Kind::kIntHash) {
    if (test.type != domain_type || test.IsUnsigned() ||
        test.Collation() != 0) {
      return std::nullopt;
    }
    const int8_t hit = ProbeInt64(test.value.int_value);
    if (hit < 0) {
      return Value();
    }
    return Value(hit != 0);
  }
  if (kind == Kind::kStringHash) {
    if (test.type != ValueType::kVarChar || test.Collation() != 0 ||
        test.IsInterval() || test.IsJson()) {
      return std::nullopt;
    }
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
  if (!child_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "IN expression has null child");
  }
  return TryMembership(*child_, list_, *this, row, schema);
}

StatusOr<Value> InExpression::TryEvaluate(const Row* left,
                                          const Schema& left_schema,
                                          const Row* right,
                                          const Schema& right_schema) const {
  if (!child_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "IN expression has null child");
  }
  return TryMembership(*child_, list_, *this, left, left_schema, right,
                       right_schema);
}

// Context-aware form: same three-valued membership as the plain evaluator
// with the context threaded into every child (A1 stage 2).
StatusOr<Value> InExpression::TryEvaluate(const Row& row, const Schema& schema,
                                          EvaluationContext& context) const {
  if (!child_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "IN expression has null child");
  }
  return TryMembership(*child_, list_, *this, row, schema, context);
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
