/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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
#include "common/query_grant.hpp"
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

constexpr size_t kMinMaterializedIndexSize = 4;
constexpr uint64_t kMaxDenseBitsetBits = (64ULL << 10) * 8;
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
  if (val.type == ValueType::kDate || val.type == ValueType::kTime) {
    return true;
  }
  return val.type == ValueType::kVarChar && !val.IsJson();
}

// A subquery index owns its reservation until the last reader releases it.
// Constant lists instead belong to their plan and are measured with it.
struct GrantedIndex {
  explicit GrantedIndex(QueryMemoryGrant::LocalBatchCache reservation)
      : charge(std::move(reservation)) {}
  QueryMemoryGrant::LocalBatchCache charge;
  CompiledInConstantSet set;
};

std::shared_ptr<const CompiledInConstantSet> CompileIntegerKeys(
    size_t size, ValueType domain, size_t count, int64_t mn, int64_t mx,
    const auto& read, QueryMemoryGrant* grant) {
  const uint64_t span = static_cast<uint64_t>(mx) - static_cast<uint64_t>(mn);
  const bool dense = span < kMaxDenseBitsetBits &&
                     span <= uint64_t{count} * kMaxBitsetSparsityFactor;
  if (!dense && grant && grant->SpillRequested()) return {};
  const size_t slots =
      dense ? (span >> 6U) + 1U : std::bit_ceil(std::max(size_t{8}, count * 2));
  const size_t width =
      dense ? sizeof(uint64_t) : sizeof(int64_t) + sizeof(uint8_t);
  std::shared_ptr<CompiledInConstantSet> out;
  // Reject impossible allocations before vector::assign, also on 32-bit
  // platforms where a sparse hash can exceed vector::max_size().
  constexpr size_t overhead = sizeof(GrantedIndex) + 64;
  if (slots > (static_cast<size_t>(PTRDIFF_MAX) - overhead) / width) return {};
  if (grant) {
    // Include control block and allocator overhead, with no batch refill.
    QueryMemoryGrant::LocalBatchCache charge(grant, 0);
    if (!charge.Reserve(overhead + slots * width)) return {};
    auto owner = std::make_shared<GrantedIndex>(std::move(charge));
    out = std::shared_ptr<CompiledInConstantSet>(owner, &owner->set);
  } else {
    out = std::make_shared<CompiledInConstantSet>();
  }
  out->min_val = mn;
  out->max_val = mx;
  out->domain_type = domain;
  out->compiled_list_size = size;
  out->has_null = count != size;
  if (dense) {
    out->kind = CompiledInConstantSet::Kind::kIntBitset;
    out->bitset.assign(slots, 0);
  } else {
    out->kind = CompiledInConstantSet::Kind::kIntHash;
    out->hash_mask = slots - 1;
    out->hash_keys.assign(slots, 0);
    out->hash_occupied.assign(slots, 0);
  }
  // Do not retain an index if an allocator grew the initially empty vectors
  // beyond the capacity charged above.
  if (grant &&
      (out->bitset.capacity() > slots || out->hash_keys.capacity() > slots ||
       out->hash_occupied.capacity() > slots))
    return {};
  for (size_t i = 0; i < size; ++i) {
    const auto& value = *read(i);
    if (value.IsNull()) continue;
    const int64_t v = value.value.int_value;
    if (dense) {
      const uint64_t off = static_cast<uint64_t>(v) - static_cast<uint64_t>(mn);
      out->bitset[off >> 6U] |= uint64_t{1} << (off & 63U);
    } else {
      size_t idx = static_cast<size_t>(Fmix64(static_cast<uint64_t>(v))) &
                   out->hash_mask;
      while (out->hash_occupied[idx] != 0 && out->hash_keys[idx] != v)
        idx = (idx + 1U) & out->hash_mask;
      out->hash_keys[idx] = v;
      out->hash_occupied[idx] = 1;
    }
  }
  out->ExportPhysicalView(&out->physical_view);
  return out;
}

// Validate and size a borrowed list, then populate only its chosen layout.
std::shared_ptr<const CompiledInConstantSet> CompileSet(
    size_t size, const auto& read, ValueType domain, QueryMemoryGrant* grant) {
  if (!size || size > (size_t{1} << 28U)) return {};
  size_t count = 0;
  int64_t mn = std::numeric_limits<int64_t>::max();
  int64_t mx = std::numeric_limits<int64_t>::min();
  for (size_t i = 0; i < size; ++i) {
    const Value* val = read(i);
    if (!val) return {};
    if (val->IsNull()) continue;
    if (domain == ValueType::kNull) domain = val->type;
    if (val->type != domain || !IsFastInCandidate(*val)) return {};
    ++count;
    if (domain != ValueType::kVarChar) {
      mn = std::min(mn, val->value.int_value);
      mx = std::max(mx, val->value.int_value);
    }
  }
  if (!count) return {};
  if (domain != ValueType::kVarChar)
    return CompileIntegerKeys(size, domain, count, mn, mx, read, grant);
  auto out = std::make_shared<CompiledInConstantSet>();
  out->kind = CompiledInConstantSet::Kind::kStringHash;
  out->domain_type = domain;
  out->has_null = count != size;
  out->compiled_list_size = size;
  out->string_set.reserve(count);
  for (size_t i = 0; i < size; ++i) {
    const auto& val = *read(i);
    if (!val.IsNull()) out->string_set.emplace(val.value.varchar_value);
  }
  out->ExportPhysicalView(&out->physical_view);
  return out;
}

std::shared_ptr<const CompiledInConstantSet> CompileConstantSet(
    const std::vector<Expression>& list) {
  return CompileSet(
      list.size(),
      [&](size_t i) -> const Value* {
        const auto& item = list[i];
        if (!item) return nullptr;
        const ExpressionBase& node = *item;
        if (typeid(node) != typeid(ConstantValue)) return nullptr;
        return &item->AsConstantValue().GetValue();
      },
      ValueType::kNull, nullptr);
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
StatusOr<Value> LinearMembership(const InExpression& self,
                                 const Value& child_value, Args&&... args) {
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

template <typename... Args>
StatusOr<Value> TryMembership(const InExpression& self, Args&&... args) {
  if (!self.child_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "IN expression has null child");
  }
  ASSIGN_OR_RETURN(Value, child_value, self.child_->TryEvaluate(args...));
  if (auto fast = self.TryFastProbe(child_value)) return std::move(*fast);
  return LinearMembership(self, child_value, args...);
}
}  // namespace

std::shared_ptr<const CompiledInConstantSet>
CompiledInConstantSet::CompileIntegers(std::span<const Value> values,
                                       QueryMemoryGrant* grant) {
  // Only a materialized subquery has an existing compact value array to
  // probe directly. Constant lists also need a binding for stage evaluation.
  if (values.size() < kMinMaterializedIndexSize) return {};
  try {
    return CompileSet(
        values.size(), [&](size_t i) { return &values[i]; }, ValueType::kInt64,
        grant);
  } catch (const std::bad_alloc&) {
    // Optional index only. Do not poison the cache or discard the subquery.
    return {};
  }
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

int8_t CompiledInConstantSet::ProbeString(std::string_view v) const noexcept {
  return string_set.contains(v) ? 1 : (has_null ? -1 : 0);
}

void CompiledInConstantSet::ExportPhysicalView(
    CompiledInPhysicalView* out) const noexcept {
  if (out == nullptr) return;
  *out = CompiledInPhysicalView{};
  out->has_null = has_null ? 1ULL : 0ULL;
  out->min_val = min_val;
  out->max_val = max_val;
  constexpr size_t kMaxInline = CompiledInPhysicalView::kMaxInlineKeys;
  if (kind == Kind::kIntBitset && !bitset.empty()) {
    std::array<int64_t, kMaxInline> small{};
    uint64_t n = 0;
    bool overflow_inline = false;
    for (size_t w = 0; w < bitset.size() && !overflow_inline; ++w) {
      uint64_t word = bitset[w];
      while (word != 0) {
        if (n >= kMaxInline) {
          overflow_inline = true;
          break;
        }
        const auto bit = static_cast<unsigned>(std::countr_zero(word));
        word &= word - 1;
        const uint64_t off = (static_cast<uint64_t>(w) << 6U) + bit;
        small[n++] = static_cast<int64_t>(static_cast<uint64_t>(min_val) + off);
      }
    }
    const uint64_t span =
        static_cast<uint64_t>(max_val) - static_cast<uint64_t>(min_val);
    if (!overflow_inline && n >= 1) {
      out->kind = CompiledInPhysicalView::kInlineInt;
      out->mask_or_count = n;
      out->inline_keys = small;
    } else if (span < 64) {
      out->kind = CompiledInPhysicalView::kMask64;
      out->mask_or_count = bitset[0];
    } else {
      out->kind = CompiledInPhysicalView::kBitset;
      out->mask_or_count = bitset.size();
      out->bitset = bitset.data();
    }
    return;
  }
  if (kind == Kind::kIntHash && !hash_keys.empty() && !hash_occupied.empty()) {
    std::array<int64_t, kMaxInline> small{};
    uint64_t n = 0;
    bool overflow_inline = false;
    for (size_t i = 0; i < hash_keys.size(); ++i) {
      if (hash_occupied[i] == 0) continue;
      if (n >= kMaxInline) {
        overflow_inline = true;
        break;
      }
      small[n++] = hash_keys[i];
    }
    if (!overflow_inline && n >= 1) {
      out->kind = CompiledInPhysicalView::kInlineInt;
      out->mask_or_count = n;
      out->inline_keys = small;
    } else {
      out->kind = CompiledInPhysicalView::kIntHash;
      out->mask_or_count = hash_mask;
      out->hash_keys = hash_keys.data();
      out->hash_occupied = hash_occupied.data();
    }
    return;
  }
  if constexpr (std::endian::native == std::endian::little) {
    if (kind == Kind::kStringHash && !string_set.empty() &&
        string_set.size() <= kMaxInline) {
      uint64_t n = 0;
      bool all_short = true;
      for (const std::string& s : string_set) {
        if (s.size() > 8) {
          all_short = false;
          break;
        }
        int64_t w = 0;
        if (!s.empty()) std::memcpy(&w, s.data(), s.size());
        out->inline_keys[n] = w;
        out->inline_lens[n] = static_cast<uint8_t>(s.size());
        ++n;
      }
      if (all_short) {
        out->kind = CompiledInPhysicalView::kInlineSmallStr;
        out->mask_or_count = n;
      }
    }
  }
}

StatusOr<Value> CompiledInConstantSet::LinearFallbackForIntSet(
    const Value& test) const {
  if (test.IsNull()) {
    return Value();
  }
  bool saw_null = has_null;
  auto test_item = [&](int64_t item) -> StatusOr<bool> {
    const Value rhs =
        domain_type == ValueType::kDate
            ? Value::DateFromDays(item)
            : (domain_type == ValueType::kTime ? Value::TimeFromNanos(item)
                                               : Value(item));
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
    const int8_t hit = ProbeString(test.value.varchar_value);
    return hit < 0 ? Value() : Value(hit != 0);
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

StatusOr<Value> InExpression::ProbeConstantList(const Value& test) const {
  if (!child_ || !compiled_ || !compiled_->ValidForSize(list_.size()))
    return Status::kInvalidArgument;
  if (auto fast = TryFastProbe(test)) return std::move(*fast);
  return LinearMembership(*this, test, Row{}, Schema{});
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
