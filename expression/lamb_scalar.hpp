/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP
#define TINYLAMB_EXPRESSION_LAMB_SCALAR_HPP

#include <algorithm>
#include <array>
#include <bit>
#include <compare>
#include <cstdint>
#include <map>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/function_registry.hpp"
#include "expression/numeric_cast.hpp"
#include "expression/text_encoding.hpp"
#include "type/value.hpp"

namespace tinylamb {

enum class DecimalLayout : uint8_t;

// A pure, ordered scalar DAG in a LambIR stage. Instruction i
// defines value i. Only input and literal ordinals cross the kernel ABI.
struct LambScalar {
  struct Input {
    // int64_t[] (INT64/DATE/TIME/kDec64), double[], StringSlice[],
    // Decimal128Bits[] (kDec128), or NUMERIC Value[] (kNone).
    const void* values;
    const uint64_t* nulls;
  };
  // Optional compile-time physical layout for a kInput slot (indexed by
  // inst.lhs). Non-kNumeric inputs and boxed/mixed-scale/BIGNUMERIC kNumeric
  // inputs use DecimalLayout::kNone (0) with scale 0xFF
  // (kUnspecifiedDecimalScale). Packed kDec64 (int64_t[], 8B/row) and kDec128
  // (Decimal128Bits[], 16B/row) require uniform
  // scale <= Numeric128::kMaxNumericScale (9).
  struct DecimalInput {
    DecimalLayout layout{};  // DecimalLayout::kNone (0)
    uint8_t scale{0xFFU};    // kUnspecifiedDecimalScale
    auto operator<=>(const DecimalInput&) const = default;
  };
  // One span per frame in the same order as Columns (filter first when a
  // filter is present, then each projection program; a single multi-root DAG
  // has one projection frame). An empty outer or inner span means all inputs
  // in that scope use kNone; otherwise an inner span must match that frame's
  // kInput slot count.
  using DecimalInputs = std::span<const std::span<const DecimalInput>>;
  struct Output {
    const Input* inputs;
    const int64_t* literals;
    int64_t* values;
    uint8_t* nulls;
  };
  // kSelect consumes condition (lhs), THEN (rhs), ELSE (previous ID).
  // kCoalesce returns lhs unless it is NULL, then rhs.
  enum class Kind : uint8_t {
    kInput,
    kLiteral,
    kBinary,
    kNull,
    kSelect,
    kCoalesce,
    kUnary,
    kCallBuiltin,
    kInSet,
    kIfError,
    kIsError,
    kNullIfError,
    kCast,
    kSafeCast,
    kPromoteNumeric,
    kNullIf,
    kInProbe,
    kEmptyIn,
    kCheckBool
  };
  // G1 for direct sources only. A binding describes the lifetime of the
  // external operand, not permission to move or omit the instruction.
  // In particular IN reads a query-bound set even for a row-varying probe.
  enum class BindingScope : uint8_t { kStatic, kQuery, kRow };
  struct Inst {
    // Keep the four byte-sized tags together so a full registry ID fits
    // without expanding each instruction. Operand order stays unchanged.
    constexpr Inst(Kind tag = {}, uint32_t left = {}, uint32_t right = {},
                   BinaryOperation binary = {},
                   ValueType result = ValueType::kInt64,
                   UnaryOperation operation = {},
                   ScalarFunctionId function = {}, uint8_t argc = 0)
        : kind(tag),
          op(binary),
          type(result),
          unary(operation),
          lhs(left),
          rhs(right),
          builtin(function),
          arity(argc) {}
    Kind kind;
    BinaryOperation op{};
    ValueType type{ValueType::kInt64};
    UnaryOperation unary{};
    uint32_t lhs;
    uint32_t rhs{};
    ScalarFunctionId builtin{};
    // In a single expression, the third operand immediately precedes the call.
    // A shared second operand can have ID zero or precede the first.
    uint8_t arity{};
    // Inputs, casts and control-flow joins use the same words for integers and
    // predicates. Preserve the distinction for downstream consumers.
    bool predicate_result{};
    auto operator<=>(const Inst&) const = default;
    [[nodiscard]] BindingScope Binding() const noexcept {
      if (kind == Kind::kInput) return BindingScope::kRow;
      if (kind == Kind::kLiteral || kind == Kind::kInSet)
        return BindingScope::kQuery;
      return BindingScope::kStatic;  // No external operand of its own.
    }
    [[nodiscard]] Value LiteralValue(int64_t bits) const {
      return FixedValue(type, bits);
    }
  };
  [[nodiscard]] static bool FixedWidth(ValueType type) noexcept {
    return type == ValueType::kInt64 || type == ValueType::kDouble ||
           type == ValueType::kDate || type == ValueType::kTime;
  }
  // kTimestamp/kDatetime (16B TimestampValue) and kInterval (24B IntervalValue)
  // stay excluded (fail-closed) until the B.3 multi-word stage/output ABI.
  [[nodiscard]] static bool ScalarType(ValueType type) noexcept {
    return FixedWidth(type) || type == ValueType::kNumeric || SliceInput(type);
  }
  [[nodiscard]] static Value FixedValue(ValueType type, int64_t bits) {
    if (type == ValueType::kDate) return Value::DateFromDays(bits);
    if (type == ValueType::kTime) return Value::TimeFromNanos(bits);
    if (type == ValueType::kDouble) return Value(std::bit_cast<double>(bits));
    return Value(bits);
  }
  [[nodiscard]] static bool IsLogical(BinaryOperation op) noexcept {
    return op == BinaryOperation::kAnd || op == BinaryOperation::kOr;
  }
  // XOR checks both INT64 payloads at the operation, after both children
  // have run. Only short-circuit operators need prechecked predicates.
  [[nodiscard]] static bool TakesPredicates(BinaryOperation op) noexcept {
    return IsLogical(op) || op == BinaryOperation::kXor;
  }
  [[nodiscard]] static bool IsDistinct(BinaryOperation op) noexcept {
    return op == BinaryOperation::kIsDistinctFrom ||
           op == BinaryOperation::kIsNotDistinctFrom;
  }
  [[nodiscard]] static bool IsLike(BinaryOperation op) noexcept {
    return op == BinaryOperation::kLike || op == BinaryOperation::kNotLike;
  }
  [[nodiscard]] static bool IsComparisonPredicate(BinaryOperation op) noexcept {
    return IsComparison(op) || IsDistinct(op);
  }
  [[nodiscard]] static bool Predicate(const Inst& inst) noexcept {
    if (inst.predicate_result || inst.kind == Kind::kIsError ||
        inst.kind == Kind::kInSet || inst.kind == Kind::kEmptyIn ||
        inst.kind == Kind::kCheckBool)
      return true;
    if (inst.kind == Kind::kCallBuiltin) {
      using enum ScalarFunctionId;
      return inst.builtin == kStartsWith || inst.builtin == kEndsWith ||
             inst.builtin == kContainsSubstr ||
             inst.builtin == kRegexpContains || inst.builtin == kRegexpMatch ||
             inst.builtin == kByteRegexpMatch;
    }
    if (inst.kind == Kind::kUnary)
      return inst.unary != UnaryOperation::kMinus &&
             inst.unary != UnaryOperation::kBitwiseNot;
    return inst.kind == Kind::kBinary &&
           (IsComparisonPredicate(inst.op) || IsLike(inst.op) ||
            TakesPredicates(inst.op));
  }
  [[nodiscard]] static bool HandlesError(Kind kind) noexcept {
    return kind == Kind::kIfError || kind == Kind::kIsError ||
           kind == Kind::kNullIfError;
  }
  // SAFE_CAST handles only a conversion failure, never a child error.
  [[nodiscard]] static bool IsCast(Kind kind) noexcept {
    return kind == Kind::kCast || kind == Kind::kSafeCast ||
           kind == Kind::kPromoteNumeric;
  }
  // After signature validation, these operators consume fixed SSA operands
  // in the current mask. Zero means a leaf or a non-shareable instruction.
  // In particular XOR is eager, whereas AND and OR guard the right operand.
  [[nodiscard]] static unsigned EagerArity(const Inst& inst) noexcept {
    if (IsCast(inst.kind) || inst.kind == Kind::kUnary) return 1;
    // NULLIF evaluates both operands, including a checked RHS when the
    // left is NULL.
    if (inst.kind == Kind::kNullIf) return 2;
    if (inst.kind == Kind::kBinary && !IsLogical(inst.op)) return 2;
    if (inst.kind == Kind::kCallBuiltin) return inst.arity;
    return 0;
  }
  [[nodiscard]] static bool CanCast(ValueType from, ValueType to,
                                    bool predicate,
                                    bool source_predicate) noexcept {
    using enum ValueType;
    if (source_predicate)
      return from == kInt64 &&
             (to == kInt64 ||
              (!predicate && (to == kDouble || to == kNumeric)));
    if (predicate)
      return to == kInt64 && (from == kInt64 || from == kDouble ||
                              from == kNumeric || from == kVarChar);
    return (from == kNumeric && (to == kInt64 || to == kDouble)) ||
           (to == kNumeric && (from == kInt64 || from == kDouble ||
                               from == kNumeric || from == kVarChar)) ||
           (from == kVarChar &&
            (to == kInt64 || to == kDouble || to == kDate)) ||
           (from == kDate && to == kInt64) ||
           (from == kInt64 && (to == kDouble || to == kDate)) ||
           (from == kDouble && to == kInt64);
  }
  // A guard tests earlier operands of an enclosing operation. The guard
  // of that operation supplies the next outer condition. Zero is the
  // unguarded row domain (no parent can have instruction ID zero).
  enum class Mask : uint8_t {
    kAll,
    kAfterLeft,
    kAfterBoth,
    kThen,
    kElse,
    kMissing,
    kAndRight,
    kOrRight,
    kRecovery
  };
  // A passing filter can imply a stronger condition than simple reachability.
  // Attempted operands may have failed inside an error handler.
  enum class Demand : uint8_t {
    kUnknown,
    kAttempted,
    kSucceeded,
    kTrue,
    kFalse
  };
  struct InstMeta {
    uint32_t parent{};
    uint32_t guard{};
    uint32_t handler{};
    Mask mask{Mask::kAll};
    // Which conditional edge must be resolved after this value completes.
    Mask next{Mask::kAll};
    BindingScope scope{BindingScope::kStatic};
    Demand passing{Demand::kUnknown};
  };

  static_assert(sizeof(InstMeta) <= 16);

  // Transfer the root's TRUE requirement down one edge of the control tree.
  // A failing first argument can skip even an otherwise eager right operand.
  static Demand PassingOperand(const Inst& parent, Demand result, Mask edge) {
    using enum Demand;
    if (result == kUnknown) return kUnknown;
    if (result == kAttempted) return edge == Mask::kAll ? kAttempted : kUnknown;
    if (HandlesError(parent.kind)) {
      if (edge == Mask::kRecovery) return kUnknown;
      return parent.kind == Kind::kIsError && result == kFalse ? kSucceeded
                                                               : kAttempted;
    }
    if (parent.kind == Kind::kBinary &&
        ((parent.op == BinaryOperation::kAnd && result == kTrue) ||
         (parent.op == BinaryOperation::kOr && result == kFalse)))
      return result;
    if (edge != Mask::kAll && edge != Mask::kAfterLeft &&
        edge != Mask::kAfterBoth)
      return kUnknown;
    if (parent.kind == Kind::kUnary && (result == kTrue || result == kFalse)) {
      if (parent.unary == UnaryOperation::kNot)
        return result == kTrue ? kFalse : kTrue;
      if ((parent.unary == UnaryOperation::kIsTrue && result == kTrue) ||
          (parent.unary == UnaryOperation::kIsNotTrue && result == kFalse))
        return kTrue;
      if ((parent.unary == UnaryOperation::kIsFalse && result == kTrue) ||
          (parent.unary == UnaryOperation::kIsNotFalse && result == kFalse))
        return kFalse;
    }
    return kSucceeded;
  }

  // Valid() checks postorder and operand domains before analysis. Eager
  // DAGs have no unique parent and need only the forward scope analysis.
  [[nodiscard]] std::vector<InstMeta> Analyze() const {
    using enum Kind;
    std::vector<InstMeta> meta(code.size());
    const bool tree = HasShortCircuit();
    auto operands = [&](uint32_t id, auto visit) {
      const auto& op = code[id];
      // A probe is a use of an earlier definition, not its control parent.
      if (op.kind == kInput || op.kind == kLiteral || op.kind == kNull ||
          op.kind == kInProbe)
        return;
      visit(op.lhs, Mask::kAll);
      if (op.kind == kSelect) {
        visit(op.rhs, Mask::kThen);
        visit(id - 1, Mask::kElse);
      } else if (op.kind == kIfError) {
        visit(op.rhs, Mask::kRecovery);
      } else if (op.kind == kCoalesce) {
        visit(op.rhs, Mask::kMissing);
      } else if (op.kind == kBinary && IsLogical(op.op)) {
        visit(op.rhs, op.op == BinaryOperation::kAnd ? Mask::kAndRight
                                                     : Mask::kOrRight);
      } else if (op.kind == kBinary || op.kind == kNullIf ||
                 (op.kind == kCallBuiltin && op.arity >= 2)) {
        visit(op.rhs, Mask::kAfterLeft);
        if (op.arity == 3) visit(ThirdOperand(id), Mask::kAfterBoth);
      }
    };
    if (tree) {
      if (IsPredicate()) meta.back().passing = Demand::kTrue;
      for (auto id = static_cast<uint32_t>(code.size()); id-- > 0;) {
        operands(id, [&](uint32_t child, Mask mask) {
          auto& out = meta[child];
          out.parent = id;
          out.passing = PassingOperand(code[id], meta[id].passing, mask);
          if (mask != Mask::kAll && mask != Mask::kAfterLeft &&
              mask != Mask::kAfterBoth) {
            const auto previous =
                mask == Mask::kElse ? code[id].rhs : code[id].lhs;
            meta[previous].next = mask;
          }
          out.handler = HandlesError(code[id].kind) && child == code[id].lhs
                            ? id
                            : meta[id].handler;
          out.guard = mask == Mask::kAll ? meta[id].guard : id;
          out.mask = mask == Mask::kAll ? meta[id].mask : mask;
        });
      }
    }
    // A constant in a row-dependent arm is demanded at row scope. This
    // limits movement but does not authorize speculation past errors.
    for (uint32_t id = 0; id < code.size(); ++id) {
      auto& out = meta[id];
      out.scope = code[id].Binding();
      auto depend = [&](uint32_t def) {
        out.scope = std::max(out.scope, meta[def].scope);
      };
      if (code[id].kind == Kind::kInProbe) depend(code[id].lhs);
      operands(id, [&](uint32_t def, Mask) { depend(def); });
      if (out.guard) {
        depend(code[out.guard].lhs);
        if (out.mask == Mask::kAfterBoth) depend(code[out.guard].rhs);
      }
    }
    return meta;
  }
  [[nodiscard]] std::vector<InstMeta> ControlMeta() const {
    return HasShortCircuit() ? Analyze() : std::vector<InstMeta>{};
  }
  // A dynamic IN probe is an alias, including its physical representation.
  // Valid() requires a direct reference to the first comparison's operand.
  [[nodiscard]] uint32_t ProbeSource(uint32_t id) const noexcept {
    return code[id].kind == Kind::kInProbe ? code[id].lhs : id;
  }
  // Slice results and control-flow merges require descriptors. Other
  // consumers read the literal's frame-relative bytes directly.
  [[nodiscard]] bool MaterializeLiteral(size_t id,
                                        size_t parent) const noexcept {
    if (code[id].kind != Kind::kLiteral || !SliceInput(code[id].type))
      return false;
    if (!parent) {
      if (outputs.empty()) return id + 1 == code.size();
      // One definition has one representation across all consumers.
      return std::ranges::find(outputs, id) != outputs.end() ||
             std::ranges::any_of(code, [id](const Inst& use) {
               return use.kind == Kind::kNullIf && use.lhs == id;
             });
    }
    const auto kind = code[parent].kind;
    return (kind == Kind::kNullIf && code[parent].lhs == id) ||
           kind == Kind::kSelect || kind == Kind::kCoalesce ||
           kind == Kind::kIfError || kind == Kind::kNullIfError;
  }
  [[nodiscard]] bool NeedsArena() const noexcept {
    if (!outputs.empty() && BorrowsOutput()) return true;
    if (!code.empty() && MaterializeLiteral(code.size() - 1, 0)) return true;
    for (size_t i = 0; i < code.size(); ++i) {
      const auto& inst = code[i];
      if (inst.type == ValueType::kNumeric) return true;
      if (IsCast(inst.kind) && inst.lhs < i &&
          code[inst.lhs].type == ValueType::kVarChar)
        return true;
      if (!SliceInput(inst.type)) continue;
      if (inst.kind == Kind::kCallBuiltin) return true;
      if (i && (MaterializeLiteral(i - 1, i) ||
                (inst.lhs < i && MaterializeLiteral(inst.lhs, i)) ||
                (inst.rhs < i && MaterializeLiteral(inst.rhs, i))))
        return true;
    }
    return false;
  }
  // A validated DAG may return an earlier definition, including a
  // pointer into the arena. All such results must survive the next lane.
  [[nodiscard]] bool BorrowsOutput() const noexcept {
    if (outputs.empty()) return !code.empty() && !FixedWidth(code.back().type);
    for (auto id : outputs)
      if (id >= code.size() || !FixedWidth(code[id].type)) return true;
    return false;
  }
  [[nodiscard]] bool NeedsPostorder(bool include_xor) const noexcept {
    for (const auto& inst : code)
      if (HandlesError(inst.kind) || inst.kind == Kind::kInProbe ||
          inst.kind == Kind::kEmptyIn || inst.kind == Kind::kCheckBool ||
          (inst.kind == Kind::kNullIf && outputs.empty()) ||
          inst.kind == Kind::kSelect || inst.kind == Kind::kCoalesce ||
          (inst.kind == Kind::kBinary &&
           (include_xor ? TakesPredicates(inst.op) : IsLogical(inst.op))))
        return true;
    return false;
  }
  // A checked expression may be independent of the row even when it
  // follows a row load. Close the set over backwards edges, never across
  // guards or recovery. Only values move, not the point of failure.
  [[nodiscard]] std::vector<uint8_t> InvariantMask() const {
    using enum Kind;
    if (HasShortCircuit()) return {};
    std::vector<uint8_t> ready;
    size_t end = 0;
    for (size_t id = 0; id < code.size(); ++id) {
      const auto& op = code[id];
      // Only self-contained words survive lane-arena reclamation.
      if (!FixedWidth(op.type)) continue;
      if (op.kind == kLiteral || op.kind == kNull) {
        if (ready.empty()) ready.resize(code.size());
        ready[id] = 1;
      } else if (!ready.empty() && (op.kind == kBinary || op.kind == kUnary) &&
                 ready[op.lhs] && (op.kind == kUnary || ready[op.rhs])) {
        ready[id] = 1;
        end = id + 1;
      }
    }
    ready.resize(end);
    return ready;
  }
  [[nodiscard]] bool HasShortCircuit() const noexcept {
    return NeedsPostorder(false);
  }
  // Upper bounds on explicit slot counts so untrusted sparse ordinals cannot
  // trigger unbounded descriptor-table allocations during compilation.
  static constexpr uint32_t kMaxInputSlots = 65536;
  static constexpr uint32_t kMaxFrameSlots = 1U << 20;

  LambScalar() = default;
  LambScalar(std::vector<Inst> ops, std::vector<uint32_t> roots = {})
      : code(std::move(ops)), outputs(std::move(roots)) {
    SyncSlotCounts();
  }
  // Sets num_inputs and num_frame_slots to cover the highest referenced
  // ordinal. UINT32_MAX is intentionally left uncovered so Valid() rejects it.
  void SyncSlotCounts() noexcept {
    num_inputs = 0;
    num_frame_slots = 0;
    for (const auto& inst : code) {
      if (inst.Binding() == BindingScope::kRow) {
        if (inst.lhs < UINT32_MAX)
          num_inputs = std::max(num_inputs, inst.lhs + 1);
      } else if (inst.Binding() == BindingScope::kQuery) {
        const uint32_t slot = inst.kind == Kind::kInSet ? inst.rhs : inst.lhs;
        if (slot < UINT32_MAX)
          num_frame_slots = std::max(num_frame_slots, slot + 1);
      }
    }
  }

  std::vector<Inst> code;
  // The implicit single output is code.back(). Explicit outputs share one
  // input and literal frame. Result order need not match definition order.
  std::vector<uint32_t> outputs{};
  // Only multi-root programs with ternary calls allocate this side table.
  // An operand can have ID zero, repeat another operand or precede both.
  std::vector<uint32_t> third_operands{};
  // Explicit binding-frame sizes; ordinals may appear in any order, repeat, or
  // leave slots unused as long as every reference is strictly below the bound.
  uint32_t num_inputs{};
  uint32_t num_frame_slots{};
  [[nodiscard]] uint32_t ThirdOperand(size_t id) const noexcept {
    return outputs.empty() ? static_cast<uint32_t>(id - 1) : third_operands[id];
  }
  bool operator==(const LambScalar&) const = default;
  // Frame slots precede a variable tail. A text slot holds a word offset
  // to the byte count and payload, so a copied binding needs no relocation.
  [[nodiscard]] static std::string_view LiteralText(
      const int64_t* body) noexcept {
    return {reinterpret_cast<const char*>(body + 1),
            static_cast<size_t>(*body)};
  }
  // A static NULL needs no external binding. Like a query literal it can
  // be a complete projection, but cannot hide preceding checked work.
  [[nodiscard]] static bool ConstantLeaf(const Inst& inst) noexcept {
    return inst.kind == Kind::kLiteral || inst.kind == Kind::kNull;
  }
  // Fused filters and maps consume the same lane. Borrowed results must
  // remain live until publication in either execution mode.
  [[nodiscard]] static bool DagValue(const Inst& inst) noexcept {
    return ScalarType(inst.type);
  }
  [[nodiscard]] static bool SliceInput(ValueType type) noexcept {
    return type == ValueType::kVarChar || type == ValueType::kBytes;
  }
  [[nodiscard]] static bool ByteLength(ScalarFunctionId id,
                                       ValueType type) noexcept {
    return (type == ValueType::kBytes &&
            (id == ScalarFunctionId::kCharLength ||
             id == ScalarFunctionId::kCharacterLength ||
             id == ScalarFunctionId::kLength)) ||
           id == ScalarFunctionId::kByteLength ||
           id == ScalarFunctionId::kOctetLength;
  }
  [[nodiscard]] static bool IsTrim(ScalarFunctionId id) noexcept {
    using enum ScalarFunctionId;
    return id == kTrim || id == kLtrim || id == kRtrim;
  }
  [[nodiscard]] static bool IsSubstring(ScalarFunctionId id) noexcept {
    using enum ScalarFunctionId;
    return id == kSubstr || id == kSubstring || id == kByteSubstr ||
           id == kLeft || id == kByteLeft || id == kUtf8Left || id == kRight ||
           id == kByteRight || id == kUtf8Right;
  }
  [[nodiscard]] static std::optional<ValueType> BuiltinResult(
      ScalarFunctionId builtin, ValueType input,
      std::optional<ValueType> second = {},
      std::optional<ValueType> third = {}) noexcept {
    if (input == ValueType::kDate) {
      using enum ScalarFunctionId;
      if (builtin == kDateDiff && second == ValueType::kDate &&
          third == ValueType::kVarChar)
        return ValueType::kInt64;
      if (!third && second == ValueType::kVarChar &&
          (builtin == kDateTrunc || builtin == kLastDay || builtin == kNextDay))
        return ValueType::kDate;
    }
    if (SliceInput(input) && second == input) {
      using enum ScalarFunctionId;
      const bool bytes = input == ValueType::kBytes;
      if (third == input && (builtin == kRegexpReplace ||
                             (bytes && builtin == kByteRegexpReplace)))
        return input;
      if (!third &&
          ((builtin == kRegexpContains && !bytes) || builtin == kRegexpMatch ||
           (bytes && builtin == kByteRegexpMatch)))
        return ValueType::kInt64;
      if (!third || *third == ValueType::kInt64) {
        if (builtin == kRegexpInstr || (bytes && builtin == kByteRegexpInstr))
          return ValueType::kInt64;
        if (builtin == kRegexpExtract || builtin == kRegexpSubstr ||
            (bytes && builtin == kByteRegexpExtract))
          return input;
      }
    }
    if ((builtin == ScalarFunctionId::kLpad ||
         builtin == ScalarFunctionId::kRpad) &&
        SliceInput(input) && second == ValueType::kInt64 &&
        (!third || SliceInput(*third)))
      return input;
    if (builtin == ScalarFunctionId::kReplace && second && third &&
        SliceInput(input) && SliceInput(*second) && SliceInput(*third))
      return input;
    if (IsSubstring(builtin)) {
      using enum ScalarFunctionId;
      if (!SliceInput(input) || second != ValueType::kInt64 ||
          (third && (*third != ValueType::kInt64 ||
                     (builtin != kSubstr && builtin != kSubstring &&
                      builtin != kByteSubstr))) ||
          ((builtin == kByteSubstr || builtin == kByteLeft ||
            builtin == kByteRight) &&
           input != ValueType::kBytes) ||
          ((builtin == kUtf8Left || builtin == kUtf8Right) &&
           input != ValueType::kVarChar))
        return {};
      return input;
    }
    if (third) return {};
    if (input == ValueType::kNumeric || second == ValueType::kNumeric) {
      using enum ScalarFunctionId;
      if (!second) {
        if (builtin == kIsInf || builtin == kIsNan) return ValueType::kInt64;
        if (builtin == kAbs || builtin == kSign || builtin == kCeil ||
            builtin == kCeiling || builtin == kFloor ||
            builtin == kSafeNegate || builtin == kGreatest || builtin == kLeast)
          return ValueType::kNumeric;
      }
      if (input == ValueType::kNumeric &&
          (!second || *second == ValueType::kInt64) &&
          (builtin == kRound || builtin == kTrunc || builtin == kTruncate))
        return ValueType::kNumeric;
      if (!second) return {};
      const auto other = input == ValueType::kNumeric ? *second : input;
      if (builtin == kSafeAdd || builtin == kSafeSubtract ||
          builtin == kSafeMultiply || builtin == kSafeDivide) {
        if (other == ValueType::kDouble) return ValueType::kDouble;
        if (other == ValueType::kNumeric || other == ValueType::kInt64)
          return ValueType::kNumeric;
      }
      if ((other == ValueType::kNumeric || other == ValueType::kInt64) &&
          (builtin == kMod || builtin == kDiv || builtin == kGreatest ||
           builtin == kLeast))
        return ValueType::kNumeric;
      return {};
    }
    if (input == ValueType::kDate) {
      using enum ScalarFunctionId;
      if (!second && (IsIntegerDatePart(builtin) || builtin == kUnixDate))
        return ValueType::kInt64;
      if ((!second && builtin == kLastDay) ||
          (second == ValueType::kInt64 && builtin == kAddMonths))
        return ValueType::kDate;
      if (second == ValueType::kDate && builtin == kMonthsBetween)
        return ValueType::kDouble;
      return {};
    }
    if (!second && input == ValueType::kInt64 &&
        builtin == ScalarFunctionId::kDateFromUnixDate)
      return ValueType::kDate;
    if (SliceInput(input)) {
      using enum ScalarFunctionId;
      if (builtin == kSafeConvertBytesToString && input != ValueType::kBytes)
        return {};
      if (!second && TextEncoding::Encodes(builtin)) return ValueType::kVarChar;
      if (!second && TextEncoding::Decodes(builtin)) return ValueType::kBytes;
      if (!second &&
          (builtin == kUpper || builtin == kLower || builtin == kReverse ||
           (builtin == kByteReverse && input == ValueType::kBytes)))
        return input;
      if (IsTrim(builtin) && (!second || *second == input)) return input;
      if (second) {
        if (builtin == kRepeat && *second == ValueType::kInt64) return input;
        if (!SliceInput(*second)) return {};
        if (builtin == kStrpos ||
            (builtin == kByteStrpos && input == ValueType::kBytes))
          return ValueType::kInt64;
        if (input != *second) return {};
        if (builtin == kConcat) return input;
        if (builtin == kStartsWith || builtin == kEndsWith ||
            (input == ValueType::kVarChar &&
             (builtin == kContainsSubstr || builtin == kInstr)))
          return ValueType::kInt64;
        return {};
      }
      if (builtin == kAscii ||
          (builtin == kUnicode && input == ValueType::kVarChar))
        return ValueType::kInt64;
      if (builtin == kLength || builtin == kCharacterLength ||
          builtin == kCharLength || builtin == kByteLength ||
          builtin == kOctetLength)
        return ValueType::kInt64;
      return {};
    }
    if (input != ValueType::kInt64 && input != ValueType::kDouble) return {};
    using enum ScalarFunctionId;
    if (builtin == kRound || builtin == kTrunc || builtin == kTruncate) {
      if (second && *second != ValueType::kInt64) return {};
      return input;
    }
    if (second) {
      if (*second != ValueType::kInt64 && *second != ValueType::kDouble)
        return {};
      switch (builtin) {
        case kDiv:
        case kMod:
        case kInternalBitAnd:
        case kInternalBitOr:
        case kInternalBitXor:
        case kInternalShiftLeft:
        case kInternalShiftRight:
          if (input == ValueType::kInt64 && *second == ValueType::kInt64)
            return input;
          return {};
        case kGreatest:
        case kLeast:
        case kSafeAdd:
        case kSafeSubtract:
        case kSafeMultiply:
          return input == ValueType::kDouble || *second == ValueType::kDouble
                     ? ValueType::kDouble
                     : ValueType::kInt64;
        case kPow:
        case kPower:
        case kLog:
        case kAtan2:
        case kSafeDivide:
        case kIeeeDivide:
          return ValueType::kDouble;
        default:
          return {};
      }
    }
    if (builtin == kBitCount && input == ValueType::kInt64) return input;
    switch (builtin) {
      case kGreatest:
      case kLeast:
      case kAbs:
      case kSign:
      case kSafeNegate:
      case kFloor:
      case kCeil:
      case kCeiling:
        return input;
      case kIsInf:
      case kIsNan:
        return ValueType::kInt64;
      case kLog:
      case kLog10:
      case kCbrt:
      case kExp:
      case kCos:
      case kSin:
      case kTan:
      case kAtan:
      case kRadians:
      case kDegrees:
      case kCosh:
      case kSinh:
      case kTanh:
      case kCsc:
      case kSec:
      case kCot:
      case kSech:
      case kCsch:
      case kCoth:
      case kSqrt:
      case kLn:
      case kAcos:
      case kAsin:
        return ValueType::kDouble;
      default:
        return {};
    }
  }
  [[nodiscard]] static std::optional<ValueType> UnaryResult(
      UnaryOperation op, ValueType type) noexcept {
    using enum UnaryOperation;
    if (type == ValueType::kNumeric && op == kMinus) return type;
    if ((type == ValueType::kDate || type == ValueType::kTime ||
         type == ValueType::kNumeric || SliceInput(type)) &&
        (op == kIsNull || op == kIsNotNull))
      return ValueType::kInt64;
    if (type != ValueType::kInt64 && type != ValueType::kDouble) return {};
    switch (op) {
      case kMinus:
        return type;
      case kIsNull:
      case kIsNotNull:
        return ValueType::kInt64;
      case kIsTrue:
      case kIsNotTrue:
      case kIsFalse:
      case kIsNotFalse:
      case kNot:
      case kBitwiseNot:
        if (type == ValueType::kInt64) return type;
        return {};
    }
    return {};
  }
  [[nodiscard]] static std::optional<ValueType> BranchResult(
      ValueType lhs, ValueType rhs) noexcept {
    using enum ValueType;
    if (lhs == rhs &&
        (lhs == kDate || lhs == kTime || lhs == kNumeric || SliceInput(lhs)))
      return lhs;
    if ((lhs != kInt64 && lhs != kDouble) || (rhs != kInt64 && rhs != kDouble))
      return {};
    return lhs == kDouble || rhs == kDouble ? kDouble : kInt64;
  }
  [[nodiscard]] static std::optional<ValueType> BinaryResult(
      BinaryOperation op, ValueType lhs, ValueType rhs) noexcept {
    using enum ValueType;
    if (lhs == kNumeric || rhs == kNumeric) {
      const auto other = lhs == kNumeric ? rhs : lhs;
      if (other != kNumeric && other != kInt64 && other != kDouble) return {};
      if (IsComparisonPredicate(op)) return kInt64;
      if (op == BinaryOperation::kModulo && other != kDouble) return kNumeric;
      if (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract ||
          op == BinaryOperation::kMultiply || op == BinaryOperation::kDivide)
        return other == kDouble ? kDouble : kNumeric;
      return {};
    }
    if (lhs == rhs && SliceInput(lhs) &&
        (IsComparisonPredicate(op) || (lhs == kVarChar && IsLike(op))))
      return kInt64;
    if (lhs == kDate && rhs == kDate &&
        (IsComparisonPredicate(op) || op == BinaryOperation::kSubtract))
      return kInt64;
    if (lhs == kTime && rhs == kTime && IsComparisonPredicate(op))
      return kInt64;
    if ((lhs == kDate && rhs == kInt64 &&
         (op == BinaryOperation::kAdd || op == BinaryOperation::kSubtract)) ||
        (lhs == kInt64 && rhs == kDate && op == BinaryOperation::kAdd))
      return kDate;
    if ((lhs != kInt64 && lhs != kDouble) || (rhs != kInt64 && rhs != kDouble))
      return {};
    if (TakesPredicates(op) || op == BinaryOperation::kModulo ||
        op == BinaryOperation::kShiftLeft ||
        op == BinaryOperation::kShiftRight) {
      if (lhs != kInt64 || rhs != kInt64) return {};
      return kInt64;
    }
    if (IsComparisonPredicate(op)) return kInt64;
    if (op == BinaryOperation::kDivide) return kDouble;
    if (op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
        op != BinaryOperation::kMultiply)
      return {};
    return lhs == kDouble || rhs == kDouble ? kDouble : kInt64;
  }
  [[nodiscard]] bool IsPredicate() const noexcept {
    return outputs.empty() && !code.empty() && Predicate(code.back());
  }
  struct Bindings {
    bool row{};
    bool query{};
    [[nodiscard]] bool Accepts(const Input* inputs,
                               const int64_t* literals) const noexcept {
      return (!row || inputs) && (!query || literals);
    }
  };
  [[nodiscard]] Bindings RequiredBindings() const noexcept {
    Bindings result;
    for (const auto& inst : code) {
      result.row |= inst.Binding() == BindingScope::kRow;
      result.query |= inst.Binding() == BindingScope::kQuery;
    }
    return result;
  }
  // Columns are physical ordinals in one input batch, filter first. Link
  // only definitions that must have succeeded on every passing lane.
  struct Dominance {
    struct Alias {
      size_t frame;
      uint32_t slot, filter_slot;
    };
    // Zero means evaluate locally. Otherwise one plus a filter definition ID.
    std::vector<std::vector<uint32_t>> sources;
    std::vector<Alias> aliases;
    std::vector<InstMeta> filter_meta;
  };
  using Columns = std::span<const std::span<const size_t>>;
  [[nodiscard]] std::optional<Dominance> LinkPassingRows(
      std::span<const LambScalar* const> projections, Columns columns) const {
    if (columns.size() != projections.size() + 1 || !Valid() ||
        !IsPredicate() || !outputs.empty())
      return {};
    Dominance links;
    std::map<std::tuple<Inst, size_t, uint32_t>, uint32_t> defs;
    links.filter_meta = ControlMeta();
    for (size_t frame = 0; frame < columns.size(); ++frame) {
      const auto* program = frame ? projections[frame - 1] : this;
      if (!program || (frame && !program->Valid()) ||
          columns[frame].size() != program->num_inputs)
        return {};
      std::vector<uint32_t> ids(program->code.size());
      for (uint32_t id = 0; id < ids.size(); ++id) {
        auto inst = program->code[id];
        using enum Kind;
        size_t column = 0;
        if (inst.kind == kInput) {
          column = columns[frame][inst.lhs];
          inst.lhs = 0;
        }
        if (!DagValue(inst)) continue;
        if (!frame && !links.filter_meta.empty()) {
          const auto demand = links.filter_meta[id].passing;
          if (demand == Demand::kUnknown ||
              (demand == Demand::kAttempted && inst.kind != kInput))
            continue;
        }
        uint32_t third = 0;
        if (inst.kind != kInput && inst.kind != kNull) {
          const auto arity = EagerArity(inst);
          if (!arity || !ids[inst.lhs]) continue;
          inst.lhs = ids[inst.lhs] - 1;
          if (arity >= 2) {
            if (!ids[inst.rhs]) continue;
            inst.rhs = ids[inst.rhs] - 1;
          }
          if (arity == 3) {
            third = ids[program->ThirdOperand(id)];
            if (!third) continue;
          }
        }
        const auto key = std::tuple{inst, column, third};
        if (!frame) {
          auto [it, fresh] = defs.try_emplace(key, id + 1);
          ids[id] = it->second;
          if (fresh) continue;
        } else {
          auto it = defs.find(key);
          if (it == defs.end()) continue;
          ids[id] = it->second;
        }
        if (inst.kind == kInput) {
          const uint32_t slot = program->code[id].lhs;
          const uint32_t filter_slot = code[ids[id] - 1].lhs;
          if (frame || slot != filter_slot)
            links.aliases.push_back({frame, slot, filter_slot});
        }
      }
      if (frame) links.sources.push_back(std::move(ids));
    }
    return links;
  }
  [[nodiscard]] bool Valid() const noexcept {
    uint32_t id = 0;
    uint32_t pending_probes = 0;
    if (code.empty() || code.size() > UINT32_MAX ||
        num_inputs > kMaxInputSlots || num_frame_slots > kMaxFrameSlots)
      return false;
    if (!third_operands.empty() &&
        (outputs.empty() || third_operands.size() != code.size()))
      return false;
    // Track per-slot (type, predicate_result) for kInput and (kind, type) for
    // query frame slots without allocating O(num_inputs) for sparse frames.
    constexpr uint32_t kInlineSlots = 64;
    std::array<uint8_t, kInlineSlots> small_in{};
    std::array<uint8_t, kInlineSlots> small_frame{};
    std::unique_ptr<std::pair<uint32_t, uint8_t>[]> big_in;
    std::unique_ptr<std::pair<uint32_t, uint8_t>[]> big_frame;
    size_t big_in_count = 0, big_frame_count = 0;
    auto record_slot = [&](uint32_t slot, uint8_t tag, uint32_t bound,
                           std::array<uint8_t, kInlineSlots>& small,
                           std::unique_ptr<std::pair<uint32_t, uint8_t>[]>& big,
                           size_t& big_count) noexcept -> bool {
      if (slot >= bound) return false;
      if (bound <= kInlineSlots) {
        if (small[slot] != 0 && small[slot] != tag) return false;
        small[slot] = tag;
        return true;
      }
      if (!big) {
        big.reset(new (std::nothrow) std::pair<uint32_t, uint8_t>[code.size()]);
        if (!big) return false;
      }
      big[big_count++] = {slot, tag};
      return true;
    };
    bool has_third = false;
    // A predicate may precede a complete right subtree, even for eager
    // XOR. Fixed-width DAGs may still share operands.
    const bool tree = NeedsPostorder(outputs.empty());
    auto first = [&](uint32_t node) {
      while (HandlesError(code[node].kind) || IsCast(code[node].kind) ||
             code[node].kind == Kind::kUnary ||
             code[node].kind == Kind::kCallBuiltin ||
             code[node].kind == Kind::kInSet ||
             code[node].kind == Kind::kEmptyIn ||
             code[node].kind == Kind::kCheckBool ||
             code[node].kind == Kind::kNullIf ||
             code[node].kind == Kind::kBinary ||
             code[node].kind == Kind::kSelect ||
             code[node].kind == Kind::kCoalesce)
        node = code[node].lhs;
      return node;
    };
    for (const auto& inst : code) {
      if (!third_operands.empty() && inst.arity != 3 &&
          third_operands[id] != UINT32_MAX)
        return false;
      // Row and query slots are independent ordinal spaces; arbitrary order,
      // duplicate references (with identical tag), and unused slots are valid.
      static_assert(kValueTypeCount < 64);
      switch (inst.Binding()) {
        case BindingScope::kStatic:
          break;
        case BindingScope::kQuery: {
          const bool is_in = inst.kind == Kind::kInSet;
          const uint32_t slot = is_in ? inst.rhs : inst.lhs;
          if (!is_in && static_cast<uint8_t>(inst.type) >= kValueTypeCount)
            return false;
          const auto tag = static_cast<uint8_t>(
              is_in ? 0x80U : (static_cast<uint8_t>(inst.type) + 1U));
          if (!record_slot(slot, tag, num_frame_slots, small_frame, big_frame,
                           big_frame_count))
            return false;
          break;
        }
        case BindingScope::kRow: {
          if (static_cast<uint8_t>(inst.type) >= kValueTypeCount) return false;
          const auto tag = static_cast<uint8_t>(
              ((static_cast<uint8_t>(inst.type) + 1U) << 1U) |
              (inst.predicate_result ? 1U : 0U));
          if (!record_slot(inst.lhs, tag, num_inputs, small_in, big_in,
                           big_in_count))
            return false;
          break;
        }
      }
      if (inst.kind != Kind::kUnary && inst.unary != UnaryOperation{})
        return false;
      if (inst.kind != Kind::kCallBuiltin &&
          (inst.arity || inst.builtin != ScalarFunctionId::kUnknown))
        return false;
      if (inst.predicate_result &&
          (inst.type != ValueType::kInt64 ||
           (!(inst.kind == Kind::kInput &&
              (tree || !outputs.empty() || id + 1 < code.size())) &&
            inst.kind != Kind::kNull && inst.kind != Kind::kCast &&
            inst.kind != Kind::kSafeCast && inst.kind != Kind::kSelect &&
            inst.kind != Kind::kCoalesce && inst.kind != Kind::kIfError &&
            inst.kind != Kind::kNullIfError)))
        return false;
      // A scalar predicate must be consumed immediately. The consumer
      // validates the operation, including explicit numeric conversions.
      if (outputs.empty() && !tree && id + 1 != code.size() &&
          Predicate(inst) &&
          (code[id + 1].lhs != id ||
           (code[id + 1].kind != Kind::kUnary && !IsCast(code[id + 1].kind))))
        return false;
      switch (inst.kind) {
        case Kind::kIsError:
        case Kind::kNullIfError:
          if (inst.lhs >= id || inst.lhs != id - 1 || inst.rhs ||
              inst.op != BinaryOperation{} ||
              (inst.kind == Kind::kNullIfError &&
               inst.predicate_result != Predicate(code[inst.lhs])) ||
              inst.type != (inst.kind == Kind::kIsError ? ValueType::kInt64
                                                        : code[inst.lhs].type))
            return false;
          break;
        case Kind::kPromoteNumeric:
          if (inst.rhs || inst.lhs >= id ||
              code[inst.lhs].type != ValueType::kInt64 ||
              inst.type != ValueType::kNumeric)
            return false;
          [[fallthrough]];
        case Kind::kCast:
        case Kind::kSafeCast:
          // For a decimal target rhs is the type immediate, not an SSA edge.
          if (inst.lhs >= id ||
              (inst.type == ValueType::kNumeric
                   ? !NumericCastSpec::Valid(inst.rhs)
                   : inst.rhs != 0) ||
              inst.op != BinaryOperation{} || (tree && inst.lhs != id - 1) ||
              (inst.kind == Kind::kPromoteNumeric &&
               Predicate(code[inst.lhs])) ||
              !CanCast(code[inst.lhs].type, inst.type, inst.predicate_result,
                       Predicate(code[inst.lhs])))
            return false;
          break;
        case Kind::kCheckBool:
          if (inst.lhs >= id || inst.lhs != id - 1 || inst.rhs ||
              !IsLogical(inst.op) || inst.type != ValueType::kInt64 ||
              code[inst.lhs].type != ValueType::kInt64 ||
              Predicate(code[inst.lhs]))
            return false;
          break;
        case Kind::kEmptyIn:
        case Kind::kInProbe:
          if (inst.lhs >= id || inst.rhs || inst.op != BinaryOperation{} ||
              Predicate(code[inst.lhs]) ||
              code[inst.lhs].kind == Kind::kInProbe)
            return false;
          if (inst.kind == Kind::kEmptyIn) {
            if (inst.type != ValueType::kInt64 || inst.lhs != id - 1)
              return false;
          } else {
            if (inst.type != code[inst.lhs].type) return false;
            ++pending_probes;
          }
          break;
        case Kind::kInSet: {
          // rhs indexes the execution frame rather than another definition.
          if (inst.lhs >= id || (tree && inst.lhs != id - 1) ||
              inst.type != ValueType::kInt64 || inst.op != BinaryOperation{} ||
              Predicate(code[inst.lhs]) ||
              code[inst.lhs].kind == Kind::kLiteral)
            return false;
          const auto domain = code[inst.lhs].type;
          if (domain != ValueType::kInt64 && domain != ValueType::kDate &&
              domain != ValueType::kVarChar)
            return false;
          break;
        }
        case Kind::kCallBuiltin: {
          if (!inst.arity || inst.arity > 3 || (inst.arity == 1 && inst.rhs) ||
              inst.lhs >= id || inst.op != BinaryOperation{} ||
              Predicate(code[inst.lhs]))
            return false;
          std::optional<ValueType> second, third;
          if (inst.arity == 3) {
            if (outputs.empty()) {
              if (!inst.rhs || inst.rhs >= id - 1 ||
                  (tree && first(id - 1) != inst.rhs + 1))
                return false;
            } else if (third_operands.empty())
              return false;
            const auto last = ThirdOperand(id);
            if (last >= id || Predicate(code[last])) return false;
            third = code[last].type;
            has_third = true;
          }
          if (inst.arity >= 2) {
            if ((outputs.empty() && inst.rhs <= inst.lhs) || inst.rhs >= id ||
                Predicate(code[inst.rhs]) ||
                (tree && ((inst.arity != 3 && inst.rhs != id - 1) ||
                          first(inst.rhs) != inst.lhs + 1)))
              return false;
            second = code[inst.rhs].type;
          } else if (tree && inst.lhs != id - 1)
            return false;
          if (BuiltinResult(inst.builtin, code[inst.lhs].type, second, third) !=
              inst.type)
            return false;
          break;
        }
        case Kind::kUnary:
          if (inst.lhs >= id || inst.rhs || inst.op != BinaryOperation{} ||
              (tree && inst.lhs != id - 1) ||
              (Predicate(code[inst.lhs]) && !Predicate(inst)) ||
              UnaryResult(inst.unary, code[inst.lhs].type) != inst.type)
            return false;
          break;
        case Kind::kNull:
          if (inst.lhs) return false;
          [[fallthrough]];
        case Kind::kInput:
        case Kind::kLiteral:
          if ((!FixedWidth(inst.type) && !SliceInput(inst.type) &&
               inst.type != ValueType::kNumeric) ||
              inst.rhs != 0 || inst.op != BinaryOperation{})
            return false;
          break;
        case Kind::kIfError:
        case Kind::kSelect:
        case Kind::kCoalesce: {
          // Check all edges before following them. The trailing operand
          // ends immediately before this instruction.
          const bool select = inst.kind == Kind::kSelect;
          if (inst.op != BinaryOperation{} || inst.lhs >= id ||
              inst.rhs >= id || (select && !Predicate(code[inst.lhs])) ||
              first(inst.rhs) != inst.lhs + 1 ||
              (select ? first(id - 1) != inst.rhs + 1 : inst.rhs != id - 1))
            return false;
          const auto& arm = code[select ? inst.rhs : inst.lhs];
          auto compatible = [&](const Inst& child) {
            return (child.kind == Kind::kNull && !child.predicate_result) ||
                   Predicate(child) == inst.predicate_result;
          };
          if (!compatible(arm) || !compatible(code[id - 1]) ||
              BranchResult(arm.type, code[id - 1].type) != inst.type)
            return false;
          break;
        }
        case Kind::kNullIf:
          if (inst.op != BinaryOperation::kEquals || inst.lhs >= id ||
              inst.rhs >= id || inst.type != code[inst.lhs].type)
            return false;
          [[fallthrough]];
        case Kind::kBinary:
          if (inst.lhs >= id || inst.rhs >= id ||
              (inst.op != BinaryOperation::kXor &&
               (Predicate(code[inst.lhs]) != IsLogical(inst.op) ||
                Predicate(code[inst.rhs]) != IsLogical(inst.op))) ||
              (tree &&
               (inst.rhs != id - 1 || first(inst.rhs) != inst.lhs + 1)) ||
              BinaryResult(inst.op, code[inst.lhs].type, code[inst.rhs].type) !=
                  (inst.kind == Kind::kNullIf ? ValueType::kInt64 : inst.type))
            return false;
          // Each alias must be the probe of the very next equality in a
          // left-folded OR. The previous equality necessarily ran on every
          // lane reaching this arm, even when its result was UNKNOWN.
          if (inst.op == BinaryOperation::kOr && pending_probes) {
            const auto& right = code[inst.rhs];
            if (right.kind == Kind::kBinary &&
                right.op == BinaryOperation::kEquals &&
                code[right.lhs].kind == Kind::kInProbe) {
              const auto& left = code[inst.lhs];
              if (left.kind != Kind::kBinary) return false;
              const auto& prev =
                  left.op == BinaryOperation::kOr ? code[left.rhs] : left;
              if (prev.kind != Kind::kBinary ||
                  prev.op != BinaryOperation::kEquals ||
                  code[right.lhs].lhs != ProbeSource(prev.lhs) ||
                  (left.op == BinaryOperation::kOr &&
                   code[prev.lhs].kind != Kind::kInProbe))
                return false;
              --pending_probes;
            }
          }
          break;
        default:
          return false;
      }
      ++id;
    }
    if (pending_probes) return false;
    auto consistent = [](std::pair<uint32_t, uint8_t>* data,
                         size_t count) noexcept {
      if (count <= 1) return true;
      std::sort(data, data + count);
      for (size_t i = 1; i < count; ++i)
        if (data[i].first == data[i - 1].first &&
            data[i].second != data[i - 1].second)
          return false;
      return true;
    };
    if (!consistent(big_in.get(), big_in_count) ||
        !consistent(big_frame.get(), big_frame_count))
      return false;
    if (!outputs.empty()) {
      // Prove reachability before allowing an otherwise dead checked operation
      // to introduce an observable error.
      if (has_third != !third_operands.empty() || outputs.size() < 2 ||
          outputs.size() > UINT32_MAX ||
          (!EagerArity(code.back()) && !ConstantLeaf(code.back())))
        return false;
      std::unique_ptr<bool[]> live(new (std::nothrow) bool[code.size()]{});
      if (!live) return false;
      for (auto root : outputs) {
        // Passthrough slice columns are gathered directly from the input.
        if (root >= code.size() ||
            (code[root].kind == Kind::kInput && SliceInput(code[root].type)))
          return false;
        live[root] = true;
      }
      for (size_t i = code.size(); i-- > 0;) {
        const auto& inst = code[i];
        if (!live[i] || !DagValue(inst)) return false;
        if (inst.kind == Kind::kInput || ConstantLeaf(inst)) continue;
        const auto arity = EagerArity(inst);
        if (!arity) return false;
        live[inst.lhs] = true;
        if (arity >= 2) live[inst.rhs] = true;
        if (arity == 3) live[ThirdOperand(i)] = true;
      }
      return true;
    }
    if (code.back().kind == Kind::kInput || ConstantLeaf(code.back()))
      return code.size() == 1;
    return (HandlesError(code.back().kind) || IsCast(code.back().kind) ||
            code.back().kind == Kind::kUnary ||
            code.back().kind == Kind::kCallBuiltin ||
            code.back().kind == Kind::kInSet ||
            code.back().kind == Kind::kEmptyIn ||
            code.back().kind == Kind::kCheckBool ||
            code.back().kind == Kind::kNullIf ||
            code.back().kind == Kind::kBinary ||
            code.back().kind == Kind::kSelect ||
            code.back().kind == Kind::kCoalesce) &&
           (!tree || first(id - 1) == 0);
  }
};
static_assert(sizeof(LambScalar::Inst) <= 16);
}  // namespace tinylamb
#endif
