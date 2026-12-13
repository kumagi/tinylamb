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
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <new>
#include <ostream>
#include <string>
#include <typeinfo>
#include <unordered_set>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/process.hpp"
#include "expression/binary_expression.hpp"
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

std::atomic<bool>& FastInDisabledFlag() noexcept {
  static std::atomic<bool> disabled{[]() noexcept {
    try {
      const char* env = platform::GetEnv("TINYLAMB_DISABLE_FAST_IN");
      return env != nullptr && env[0] != '\0' && env[0] != '0';
    } catch (const std::bad_alloc&) {
      return false;
    }
  }()};
  return disabled;
}

[[nodiscard]] inline uint64_t MixInt64(int64_t v) noexcept {
  auto x = static_cast<uint64_t>(v);
  x ^= x >> 33U;
  x *= 0xff51afd7ed558ccdULL;
  x ^= x >> 33U;
  x *= 0xc4ceb9fe1a85ec53ULL;
  x ^= x >> 33U;
  return x;
}

CompiledInConstantSet CompileConstantSet(const std::vector<Expression>& list) {
  CompiledInConstantSet out;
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
                 !val.IsInterval() && !val.IsJson() &&
                 PlainStringComparable(val.value.varchar_value)) {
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
          val.IsInterval() || val.IsJson() ||
          !PlainStringComparable(val.value.varchar_value)) {
        return {};
      }
      str_vals.emplace_back(val.value.varchar_value);
    }
  }

  if (!seen_non_null) {
    return {};
  }

  out.domain_type = domain;
  out.has_null = has_null;
  out.compiled_list_size = list.size();

  if (domain == ValueType::kInt64 || domain == ValueType::kDate) {
    int64_t mn = int_vals[0];
    int64_t mx = int_vals[0];
    for (const int64_t v : int_vals) {
      mn = std::min(mn, v);
      mx = std::max(mx, v);
    }
    out.min_val = mn;
    out.max_val = mx;
    const uint64_t span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
    if (span <= kMaxDenseBitsetSpan) {
      out.kind = CompiledInConstantSet::Kind::kIntBitset;
      out.bitset.assign((span >> 6U) + 1U, 0ULL);
      for (const int64_t v : int_vals) {
        const uint64_t off =
            static_cast<uint64_t>(v) - static_cast<uint64_t>(mn);
        out.bitset[off >> 6U] |= uint64_t{1} << (off & 63U);
      }
    } else {
      out.kind = CompiledInConstantSet::Kind::kIntHash;
      size_t cap = 8;
      while (cap < int_vals.size() * 2U) {
        cap <<= 1U;
      }
      out.hash_keys.assign(cap, 0);
      out.hash_occupied.assign(cap, 0);
      out.hash_mask = cap - 1U;
      for (const int64_t v : int_vals) {
        size_t idx = static_cast<size_t>(MixInt64(v)) & out.hash_mask;
        while (out.hash_occupied[idx] != 0) {
          if (out.hash_keys[idx] == v) {
            break;
          }
          idx = (idx + 1U) & out.hash_mask;
        }
        out.hash_keys[idx] = v;
        out.hash_occupied[idx] = 1;
      }
    }
  } else {
    out.kind = CompiledInConstantSet::Kind::kStringHash;
    out.string_set.reserve(str_vals.size());
    for (const std::string_view sv : str_vals) {
      out.string_set.emplace(sv);
    }
  }

  return out;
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
    if (!child_value.IsNull() && !candidate.IsNull() &&
        HaveConflictingCollations(child_value, candidate)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Collation conflict between the IN operands");
    }
    saw_null |= candidate.IsNull();
    if (!child_value.IsNull() && !candidate.IsNull()) {
      ASSIGN_OR_RETURN(
          Value, match,
          TryEvaluateBinary(BinaryOperation::kEquals, child_value, candidate));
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
    const int64_t v = test.value.int_value;
    if (v < min_val || v > max_val) {
      return has_null ? Value() : Value(false);
    }
    if (kind == Kind::kIntBitset) {
      const uint64_t off =
          static_cast<uint64_t>(v) - static_cast<uint64_t>(min_val);
      const bool hit = ((bitset[off >> 6U] >> (off & 63U)) & 1ULL) != 0ULL;
      if (hit) {
        return Value(true);
      }
      return has_null ? Value() : Value(false);
    }
    size_t idx = static_cast<size_t>(MixInt64(v)) & hash_mask;
    while (hash_occupied[idx] != 0) {
      if (hash_keys[idx] == v) {
        return Value(true);
      }
      idx = (idx + 1U) & hash_mask;
    }
    return has_null ? Value() : Value(false);
  }
  if (kind == Kind::kStringHash) {
    if (test.type != ValueType::kVarChar || test.Collation() != 0 ||
        test.IsInterval() || test.IsJson() ||
        !PlainStringComparable(test.value.varchar_value)) {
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

std::optional<Value> InExpression::TryFastProbe(
    const Value& test) const noexcept {
  if (FastInDisabledFlag().load(std::memory_order_relaxed) ||
      !compiled_.ValidForSize(list_.size())) {
    return std::nullopt;
  }
  return compiled_.Probe(test);
}

void InExpression::SetFastInDisabledForTest(bool disabled) noexcept {
  FastInDisabledFlag().store(disabled, std::memory_order_relaxed);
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
