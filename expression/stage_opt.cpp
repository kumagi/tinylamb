/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/stage_opt.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <string_view>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/data_chunk.hpp"
#include "expression/exact_sum.hpp"
#include "expression/function_registry.hpp"
#include "type/date.hpp"

namespace tinylamb {
namespace {

using Inst = LambScalar::Inst;
using InstMeta = LambScalar::InstMeta;
using Kind = LambScalar::Kind;
using MaskOp = LambScalar::MaskOp;

[[nodiscard]] bool IsIntegerLike(ValueType type) noexcept {
  return type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime;
}

[[nodiscard]] bool IsCommutativeBinary(const Inst& inst) noexcept {
  if (inst.kind == Kind::kBinary) {
    switch (inst.op) {
      case BinaryOperation::kAdd:
      case BinaryOperation::kMultiply:
      case BinaryOperation::kEquals:
      case BinaryOperation::kNotEquals:
      case BinaryOperation::kIsDistinctFrom:
      case BinaryOperation::kIsNotDistinctFrom:
      case BinaryOperation::kXor:
        return true;
      default:
        return false;
    }
  }
  if (inst.kind == Kind::kCallBuiltin && inst.arity == 2) {
    switch (inst.builtin) {
      case ScalarFunctionId::kSafeAdd:
      case ScalarFunctionId::kSafeMultiply:
      case ScalarFunctionId::kInternalBitAnd:
      case ScalarFunctionId::kInternalBitOr:
      case ScalarFunctionId::kInternalBitXor:
        return true;
      default:
        return false;
    }
  }
  return false;
}

// CAST(INT64 AS DATE) validates via TryFormatDateDays, which rejects year <= 0
// (days < 0001-01-01 == -719162), strictly tighter than kDateMinDays.
inline constexpr int64_t kCastDateMinDays = -719162;
static_assert(std::chrono::sys_days{std::chrono::year{1} /
                                    std::chrono::January / 1}
                  .time_since_epoch()
                  .count() == kCastDateMinDays);

[[nodiscard]] std::pair<NullState, FactStrength> JoinNullWithStrength(
    NullState a, FactStrength sa, NullState b, FactStrength sb) noexcept {
  const NullState joined = JoinNullState(a, b);
  if (joined != NullState::kMayNull) {
    return {joined, MeetFactStrength(sa, sb)};
  }
  return {NullState::kMayNull, FactStrength::kNone};
}

[[nodiscard]] std::pair<NullState, FactStrength> StrictNullWithStrength(
    NullState a, FactStrength sa, NullState b, FactStrength sb) noexcept {
  if (a == NullState::kAlwaysNull && b == NullState::kAlwaysNull) {
    return {NullState::kAlwaysNull, JoinFactStrength(sa, sb)};
  }
  if (a == NullState::kAlwaysNull) return {NullState::kAlwaysNull, sa};
  if (b == NullState::kAlwaysNull) return {NullState::kAlwaysNull, sb};
  if (a == NullState::kNotNull && b == NullState::kNotNull) {
    return {NullState::kNotNull, MeetFactStrength(sa, sb)};
  }
  return {NullState::kMayNull, FactStrength::kNone};
}

[[nodiscard]] std::pair<ErrorState, FactStrength> JoinErrorWithStrength(
    ErrorState a, FactStrength sa, ErrorState b, FactStrength sb) noexcept {
  const ErrorState joined = JoinErrorState(a, b);
  if (joined == ErrorState::kNever) {
    return {ErrorState::kNever, MeetFactStrength(sa, sb)};
  }
  return {joined, FactStrength::kNone};
}

[[nodiscard]] FactStrength BinaryEmptyAwareStrength(bool a_empty,
                                                    FactStrength sa,
                                                    bool b_empty,
                                                    FactStrength sb) noexcept {
  if (a_empty && b_empty) return JoinFactStrength(sa, sb);
  if (a_empty) return sa;
  if (b_empty) return sb;
  return MeetFactStrength(sa, sb);
}

[[nodiscard]] uint8_t PositivePow2Shift(int64_t value) noexcept {
  if (value <= 1) return ScalarInstFacts::kNoPow2Shift;
  const auto u = static_cast<uint64_t>(value);
  if ((u & (u - 1)) != 0) return ScalarInstFacts::kNoPow2Shift;
  return static_cast<uint8_t>(std::countr_zero(u));
}

[[nodiscard]] std::optional<int64_t> Int64ImmValue(const LambScalar& program,
                                                   uint32_t id) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind != Kind::kImm || inst.type != ValueType::kInt64) return {};
  return program.imm_words[inst.lhs];
}

[[nodiscard]] bool SafeMaskDominates(const LambScalar& program,
                                     std::span<const InstMeta> meta,
                                     uint32_t ancestor,
                                     uint32_t node) noexcept {
  if (ancestor == LambScalar::kRootMask) return true;
  if (node == LambScalar::kRootMask) return false;
  if (meta[ancestor - 1].dom_in != 0 && meta[node - 1].dom_in != 0)
    return LambScalar::MaskDominates(meta, ancestor, node);
  while (node != ancestor && node != LambScalar::kRootMask)
    node = program.MaskOf(node - 1);
  return node == ancestor;
}

// E1: canonicalize commutative binary operands in ascending SSA ID order when
// both operands share the same type, are completely error/fatal-free in their
// subtrees, and already dominate the instruction's enclosing mask (so
// `LambScalar::Valid()`'s mask-dominance and error-order contracts hold).
size_t CanonicalizeCommutative(LambScalar& program) {
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  std::vector<uint8_t> subtree_err(n, 0);
  for (size_t i = 0; i < n; ++i) {
    uint8_t err = (meta[i].MayError() || meta[i].HasFatal()) ? 1U : 0U;
    if (err == 0) {
      program.ForEachOperand(
          static_cast<uint32_t>(i), [&](uint32_t child, LambScalar::Mask) {
            err = static_cast<uint8_t>(err | subtree_err[child]);
          });
    }
    subtree_err[i] = err;
  }
  size_t commuted = 0;
  for (size_t i = 0; i < n; ++i) {
    Inst& inst = program.code[i];
    if (!IsCommutativeBinary(inst) || inst.lhs <= inst.rhs) continue;
    if (program.code[inst.lhs].type != program.code[inst.rhs].type) continue;
    if (subtree_err[inst.lhs] != 0 || subtree_err[inst.rhs] != 0) continue;
    const uint32_t m = program.MaskOf(i);
    if (!SafeMaskDominates(program, meta, program.MaskOf(inst.lhs), m) ||
        !SafeMaskDominates(program, meta, program.MaskOf(inst.rhs), m))
      continue;
    std::swap(inst.lhs, inst.rhs);
    ++commuted;
  }
  return commuted;
}

struct GvnKey {
  uint32_t domain_id{};
  ErrorRegime regime{ErrorRegime::kStrict};
  Collation collation{Collation::kNone};
  Kind kind{Kind::kInput};
  BinaryOperation op{};
  ValueType type{ValueType::kInt64};
  UnaryOperation unary{};
  ScalarFunctionId builtin{};
  uint8_t arity{};
  bool predicate_result{};
  uint32_t op0{};
  uint32_t op1{};
  uint32_t op2{};
  uint32_t aux{};
  std::array<int64_t, 3> imm{};
  std::string_view slice_bytes{};
  std::vector<uint32_t> extra_ops{};  // Populated only for arity >= 4.

  auto operator<=>(const GvnKey&) const = default;
};

[[nodiscard]] bool IsPinnedSlot(const std::vector<uint32_t>& pinned_sorted,
                                uint32_t slot) noexcept {
  return std::binary_search(pinned_sorted.begin(), pinned_sorted.end(), slot);
}

// E6: stage-wide masked GVN + effect-aware DCE. Reuses an earlier live
// definition only when its enclosing mask strictly dominates the current
// instruction's mask (`MaskDominates`), never hoisting or widening a throwing
// instruction's domain. Preserves live `kDerivedFrame` nodes (all in
// single-root, referenced-only in multi-root, emitted first so `code.back()`
// stays a value instruction) and binding-frame sizes (`num_inputs`,
// `num_frame_slots`, `num_derived`, `imm_words`).
void RunMaskedGvnAndDce(LambScalar& program, const StageOptOptions& options,
                        StageOptStats& stats) {
  const size_t n = program.code.size();
  const auto meta = program.Analyze();

  // Keep distinct `kFrameSlot` ordinals separate whenever a `kDerivedFrame`
  // references that source slot so multi-root `Valid()`'s derived-use liveness
  // check stays satisfied and single-root accelerators (e.g. kDivMagicI64) are
  // never detached onto an un-derived sibling slot.
  std::vector<uint32_t> pinned_slots;
  if (program.num_derived > 0) {
    for (const Inst& inst : program.code) {
      if (inst.kind == Kind::kDerivedFrame) pinned_slots.push_back(inst.rhs);
    }
    std::sort(pinned_slots.begin(), pinned_slots.end());
    pinned_slots.erase(std::unique(pinned_slots.begin(), pinned_slots.end()),
                       pinned_slots.end());
  }

  std::vector<uint32_t> remap(n, 0);
  std::vector<uint32_t> eff_mask(n, LambScalar::kRootMask);
  std::vector<uint8_t> replaced(n, 0);
  std::map<GvnKey, std::vector<uint32_t>> table;
  size_t gvn_hits = 0;

  for (size_t i = 0; i < n; ++i) {
    remap[i] = static_cast<uint32_t>(i);
    const uint32_t raw_m = program.MaskOf(i);
    const uint32_t cur_m = raw_m == LambScalar::kRootMask
                               ? LambScalar::kRootMask
                               : remap[raw_m - 1] + 1U;
    eff_mask[i] = cur_m;
    const Inst& inst = program.code[i];
    if (!meta[i].IsLive() || inst.kind == Kind::kDerivedFrame) continue;
    // In single-root mode `code.back()` is the implicit root; never eliminate
    // it in place via GVN.
    if (program.outputs.empty() && i + 1 == n) continue;

    GvnKey key;
    key.domain_id = options.domain_id;
    key.regime = options.regime;
    key.collation = options.collation;
    key.kind = inst.kind;
    key.op = inst.op;
    key.type = inst.type;
    key.unary = inst.unary;
    key.builtin = inst.builtin;
    key.arity = inst.arity;
    key.predicate_result = inst.predicate_result;

    switch (inst.kind) {
      case Kind::kInput:
        if (inst.lhs < options.input_columns.size()) {
          key.aux = 1;
          key.imm[0] = std::bit_cast<int64_t>(
              static_cast<uint64_t>(options.input_columns[inst.lhs]));
        } else {
          key.op0 = inst.lhs;
        }
        break;
      case Kind::kFrameSlot:
        // Key by canonical equivalence group (`rhs`), pinning `lhs` only when
        // referenced by a live multi-root `kDerivedFrame`.
        key.op0 = inst.rhs;
        if (IsPinnedSlot(pinned_slots, inst.lhs)) key.aux = inst.lhs + 1U;
        break;
      case Kind::kImm: {
        if (LambScalar::SliceInput(inst.type)) {
          key.slice_bytes = program.ImmText(inst);
          key.aux = inst.rhs;
        } else {
          const size_t wc = LambScalar::ImmWordCount(inst.type, inst.rhs);
          for (size_t w = 0; w < wc; ++w)
            key.imm[w] = program.imm_words[inst.lhs + w];
        }
        break;
      }
      case Kind::kNull:
      case Kind::kDerivedFrame:
        break;
      case Kind::kMask:
        // A mask node refines its own parent mask; only merge sibling masks
        // sharing the exact same canonical parent mask.
        key.op0 = remap[inst.lhs];
        key.aux = cur_m;
        break;
      case Kind::kInSet:
        key.op0 = remap[inst.lhs];
        key.aux = inst.rhs;
        break;
      case Kind::kSelect:
        key.op0 = remap[inst.lhs];
        key.op1 = remap[program.SelectThen(i)];
        key.op2 = remap[program.SelectElse(i)];
        break;
      case Kind::kCallBuiltin:
        key.op0 = remap[inst.lhs];
        if (inst.arity >= 2) key.op1 = remap[program.CallArg(i, 1)];
        if (inst.arity >= 3) key.op2 = remap[program.CallArg(i, 2)];
        if (inst.arity >= 4) {
          key.extra_ops.reserve(inst.arity - 3U);
          for (uint8_t k = 3; k < inst.arity; ++k)
            key.extra_ops.push_back(remap[program.CallArg(i, k)]);
        }
        break;
      case Kind::kCast:
      case Kind::kSafeCast:
      case Kind::kPromoteNumeric:
        key.op0 = remap[inst.lhs];
        key.aux = inst.rhs;  // NumericCastSpec immediate when target is NUMERIC
        break;
      case Kind::kBinary:
      case Kind::kNullIf:
      case Kind::kCoalesce:
      case Kind::kIfError:
        key.op0 = remap[inst.lhs];
        key.op1 = remap[inst.rhs];
        break;
      case Kind::kUnary:
      case Kind::kIsError:
      case Kind::kNullIfError:
      case Kind::kEmptyIn:
      case Kind::kCheckBool:
        key.op0 = remap[inst.lhs];
        break;
    }

    auto eff_dominates = [&](uint32_t ancestor, uint32_t node) noexcept {
      if (SafeMaskDominates(program, meta, ancestor, node)) return true;
      while (node != ancestor && node != LambScalar::kRootMask)
        node = eff_mask[node - 1];
      return node == ancestor;
    };
    auto& bucket = table[key];
    bool matched = false;
    for (const uint32_t prev : bucket) {
      const uint32_t prev_m = eff_mask[prev];
      if (!eff_dominates(prev_m, cur_m)) continue;
      // Avoid forcing eager LambStageArena materialization on an earlier slice
      // literal in a wider mask that did not already materialize it.
      if (LambScalar::IsLiteralLeaf(inst.kind) &&
          LambScalar::SliceInput(inst.type) && prev_m != cur_m &&
          !meta[prev].NeedsSliceDesc() && meta[i].NeedsSliceDesc())
        continue;
      remap[i] = prev;
      replaced[i] = 1;
      ++gvn_hits;
      matched = true;
      break;
    }
    if (!matched) bucket.push_back(static_cast<uint32_t>(i));
  }

  // Recompute reachability after GVN substitution. Because `program.Valid()`
  // already forbids dead may-error/has-fatal instructions and every GVN hit
  // transfers execution to a dominating live duplicate, unreachable non-derived
  // instructions are safe to drop.
  std::vector<uint8_t> live(n, 0);
  if (program.outputs.empty()) {
    live[n - 1] = 1;
  } else {
    for (const uint32_t root : program.outputs) live[remap[root]] = 1;
  }
  for (size_t i = n; i-- > 0;) {
    if (program.code[i].kind == Kind::kDerivedFrame) {
      if (program.outputs.empty()) live[i] = 1;
      continue;
    }
    if (live[i] == 0) continue;
    if (eff_mask[i] != LambScalar::kRootMask) live[eff_mask[i] - 1] = 1;
    program.ForEachOperand(
        static_cast<uint32_t>(i),
        [&](uint32_t child, LambScalar::Mask) { live[remap[child]] = 1; });
  }
  if (!program.outputs.empty() && program.num_derived > 0) {
    std::vector<uint64_t> used_derived;
    for (uint32_t i = 0; i < n; ++i) {
      if (live[i] == 0 || program.code[i].kind == Kind::kDerivedFrame) continue;
      program.ForEachDerivedUse(
          i, [&](LambScalar::DerivedKind dk, uint32_t src) {
            used_derived.push_back(LambScalar::DerivedUseKey(dk, src));
          });
    }
    std::sort(used_derived.begin(), used_derived.end());
    for (size_t i = 0; i < n; ++i) {
      if (program.code[i].kind == Kind::kDerivedFrame &&
          std::binary_search(
              used_derived.begin(), used_derived.end(),
              LambScalar::DerivedUseKey(program.code[i].GetDerivedKind(),
                                        program.code[i].rhs))) {
        live[i] = 1;
      }
    }
  }

  size_t live_count = 0;
  size_t non_gvn_dead = 0;
  for (size_t i = 0; i < n; ++i) {
    if (live[i] != 0) {
      ++live_count;
    } else if (replaced[i] == 0) {
      ++non_gvn_dead;
    }
  }
  if (gvn_hits == 0 && live_count == n) return;

  LambScalar candidate;
  candidate.imm_words = program.imm_words;
  candidate.num_inputs = program.num_inputs;
  candidate.num_frame_slots = program.num_frame_slots;
  candidate.num_derived = program.num_derived;
  candidate.code.reserve(live_count);
  candidate.extra_operands.reserve(program.extra_operands.size());
  const bool had_masks = !program.masks.empty();
  if (had_masks) candidate.masks.reserve(live_count);

  std::vector<uint32_t> compact(n, UINT32_MAX);
  bool any_masked = false;
  // Emit live kDerivedFrame descriptors first (they carry no SSA operands,
  // live at kRootMask, and are never referenced by SSA ID) so eliminating a
  // trailing multi-root duplicate can never leave kDerivedFrame at code.back()
  // and trip Valid()'s IsValueKind(code.back().kind) check.
  if (program.num_derived > 0) {
    for (size_t i = 0; i < n; ++i) {
      if (live[i] == 0 || program.code[i].kind != Kind::kDerivedFrame) continue;
      compact[i] = static_cast<uint32_t>(candidate.code.size());
      candidate.code.push_back(program.code[i]);
      if (had_masks) candidate.masks.push_back(LambScalar::kRootMask);
    }
  }
  for (size_t i = 0; i < n; ++i) {
    if (live[i] == 0 || program.code[i].kind == Kind::kDerivedFrame) continue;
    const auto new_id = static_cast<uint32_t>(candidate.code.size());
    compact[i] = new_id;
    Inst inst = program.code[i];
    switch (inst.kind) {
      case Kind::kInput:
      case Kind::kFrameSlot:
      case Kind::kImm:
      case Kind::kNull:
      case Kind::kDerivedFrame:
        break;
      case Kind::kSelect: {
        inst.lhs = compact[remap[inst.lhs]];
        const auto off = static_cast<uint32_t>(candidate.extra_operands.size());
        candidate.extra_operands.push_back(
            compact[remap[program.SelectThen(i)]]);
        candidate.extra_operands.push_back(
            compact[remap[program.SelectElse(i)]]);
        inst.rhs = off;
        break;
      }
      case Kind::kCallBuiltin:
        inst.lhs = compact[remap[inst.lhs]];
        if (inst.arity == 2) {
          inst.rhs = compact[remap[inst.rhs]];
        } else if (inst.arity >= 3) {
          const auto off =
              static_cast<uint32_t>(candidate.extra_operands.size());
          for (uint8_t k = 1; k < inst.arity; ++k) {
            candidate.extra_operands.push_back(
                compact[remap[program.CallArg(i, k)]]);
          }
          inst.rhs = off;
        }
        break;
      case Kind::kBinary:
      case Kind::kNullIf:
      case Kind::kCoalesce:
      case Kind::kIfError:
        inst.lhs = compact[remap[inst.lhs]];
        inst.rhs = compact[remap[inst.rhs]];
        break;
      case Kind::kMask:
      case Kind::kUnary:
      case Kind::kIsError:
      case Kind::kNullIfError:
      case Kind::kCast:
      case Kind::kSafeCast:
      case Kind::kPromoteNumeric:
      case Kind::kInSet:
      case Kind::kEmptyIn:
      case Kind::kCheckBool:
        inst.lhs = compact[remap[inst.lhs]];
        break;
    }
    candidate.code.push_back(inst);
    if (had_masks) {
      const uint32_t nm = eff_mask[i] == LambScalar::kRootMask
                              ? LambScalar::kRootMask
                              : compact[eff_mask[i] - 1] + 1U;
      any_masked = any_masked || nm != LambScalar::kRootMask;
      candidate.masks.push_back(nm);
    }
  }
  if (!any_masked) candidate.masks.clear();
  if (!program.outputs.empty()) {
    candidate.outputs.reserve(program.outputs.size());
    for (const uint32_t root : program.outputs)
      candidate.outputs.push_back(compact[remap[root]]);
  }

  // Fail closed if any subtle invariant was not preserved.
  if (!candidate.Valid()) return;
  program = std::move(candidate);
  stats.gvn_eliminated += gvn_hits;
  stats.dce_eliminated += non_gvn_dead;
}

[[nodiscard]] bool IsQueryInvariantScalar(const LambScalar& program,
                                          std::span<const InstMeta> meta,
                                          uint32_t id) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind == Kind::kImm || inst.kind == Kind::kFrameSlot) return true;
  return FreqScope::Rank(meta[id].value_scope) <=
         FreqScope::Rank(FreqScopeTag::kQuery);
}

struct ExtractedBound {
  uint32_t value_id{};
  uint32_t bound_id{};
  bool is_lower{false};
};

[[nodiscard]] std::optional<ExtractedBound> ExtractInclusiveRangeBound(
    const LambScalar& program, std::span<const InstMeta> meta,
    uint32_t id) noexcept {
  const Inst& inst = program.code[id];
  if (inst.kind != Kind::kBinary) return {};
  if (inst.op != BinaryOperation::kGreaterThanEquals &&
      inst.op != BinaryOperation::kLessThanEquals)
    return {};
  const ValueType lt = program.code[inst.lhs].type;
  const ValueType rt = program.code[inst.rhs].type;
  if (lt != rt || !IsIntegerLike(lt)) return {};
  const bool lhs_inv = IsQueryInvariantScalar(program, meta, inst.lhs);
  const bool rhs_inv = IsQueryInvariantScalar(program, meta, inst.rhs);
  if (rhs_inv && !lhs_inv) {
    return ExtractedBound{inst.lhs, inst.rhs,
                          inst.op == BinaryOperation::kGreaterThanEquals};
  }
  if (lhs_inv && !rhs_inv) {
    return ExtractedBound{inst.rhs, inst.lhs,
                          inst.op == BinaryOperation::kLessThanEquals};
  }
  return {};
}

StageOptResult AnalyzeImpl(const LambScalar& program,
                           const StageOptOptions& options,
                           const StageInputGuards& guards,
                           StageOptStats stats) {
  StageOptResult result;
  result.stats = stats;
  if (!program.Valid()) return result;

  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  result.facts.resize(n);

  auto set_null = [](ScalarInstFacts& f, NullState ns,
                     FactStrength s) noexcept {
    f.null_state = ns;
    f.null_strength = ns == NullState::kMayNull ? FactStrength::kNone : s;
  };
  auto set_err = [](ScalarInstFacts& f, ErrorState es,
                    FactStrength s) noexcept {
    f.error_state = es;
    f.error_strength = es == ErrorState::kNever ? s : FactStrength::kNone;
  };
  auto set_bool_range = [](ScalarInstFacts& f) noexcept {
    if (f.null_state == NullState::kAlwaysNull) {
      f.int_range = IntRange::Empty();
      f.range_strength = f.null_strength;
    } else {
      f.int_range = IntRange::Bounded(0, 1);
      f.range_strength = FactStrength::kProven;
    }
  };
  auto set_checked_err = [&](ScalarInstFacts& f, ErrorState child_err,
                             FactStrength child_err_s,
                             FactStrength own_unchecked) noexcept {
    if (own_unchecked != FactStrength::kNone) {
      set_err(f, child_err, MeetFactStrength(child_err_s, own_unchecked));
    } else {
      set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
              FactStrength::kNone);
    }
  };

  auto add_const_spec = [&](uint32_t inst_id, ConstSpecializeHint::Kind kind,
                            uint64_t param) {
    if (result.const_spec_hints.size() >= options.max_const_specialize_hints)
      return;
    result.const_spec_hints.push_back(
        ConstSpecializeHint{inst_id, kind, param});
    ++result.stats.const_spec_hints;
  };

  // Forward pass: E1 bool_canonical, E2a-b interval & ZoneMap guard
  // propagation, E3 (val, null, err) dataflow, E4 narrowing / InRange / pow2.
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    ScalarInstFacts& f = result.facts[i];
    f.int_range = IntRange::Full();
    f.double_range = DoubleRange::Full();
    f.range_strength = FactStrength::kProven;
    set_null(f, NullState::kMayNull, FactStrength::kNone);
    set_err(f,
            meta[i].HasFatal() ? ErrorState::kMayFatal
                               : (meta[i].MayError() ? ErrorState::kMaySqlError
                                                     : ErrorState::kNever),
            FactStrength::kProven);

    switch (inst.kind) {
      case Kind::kDerivedFrame:
      case Kind::kMask:
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        f.unchecked = FactStrength::kProven;
        set_err(f, ErrorState::kNever, FactStrength::kProven);
        break;
      case Kind::kNull:
        set_null(f, NullState::kAlwaysNull, FactStrength::kProven);
        set_err(f, ErrorState::kNever, FactStrength::kProven);
        f.unchecked = FactStrength::kProven;
        f.int_range = IntRange::Empty();
        f.double_range = DoubleRange::Empty();
        f.range_strength = FactStrength::kProven;
        if (inst.type == ValueType::kDate) {
          f.date_range_check_free = FactStrength::kProven;
          f.date_clamp_redundant = FactStrength::kProven;
        }
        break;
      case Kind::kImm: {
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        set_err(f,
                meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever,
                FactStrength::kProven);
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        f.range_strength = FactStrength::kProven;
        if (IsIntegerLike(inst.type)) {
          const int64_t v = program.imm_words[inst.lhs];
          f.int_range = IntRange::Singleton(v);
          if (inst.type == ValueType::kInt64 && (v == 0 || v == 1))
            f.bool_canonical = FactStrength::kProven;
          if (inst.type == ValueType::kDate && v >= kDateMinDays &&
              v <= kDateMaxDays) {
            f.date_range_check_free = FactStrength::kProven;
            f.date_clamp_redundant = FactStrength::kProven;
          }
        } else if (inst.type == ValueType::kDouble) {
          const double d = std::bit_cast<double>(program.imm_words[inst.lhs]);
          f.double_range = DoubleRange::Singleton(d);
        }
        break;
      }
      case Kind::kFrameSlot:
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        set_err(f,
                meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever,
                FactStrength::kProven);
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        // Raw RunStage callers may pass arbitrary int64 words in a DATE frame
        // slot, so keep DATE range/clamp conservative here.
        break;
      case Kind::kInput: {
        const uint32_t slot = inst.lhs;
        set_err(f,
                meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever,
                FactStrength::kProven);
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        if (slot < guards.not_null.size() && guards.not_null[slot].value)
          set_null(f, NullState::kNotNull, FactStrength::kProven);
        if (inst.type == ValueType::kInt64 &&
            slot < guards.bool_canonical.size() &&
            guards.bool_canonical[slot].value) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
        }
        if (slot < guards.zone_maps.size()) {
          const ZoneMap* zm = guards.zone_maps[slot].value;
          if (zm != nullptr && zm->EnvelopeTrusted()) {
            if (zm->NullCount() == 0 && f.null_state != NullState::kNotNull) {
              set_null(f, NullState::kNotNull, FactStrength::kGuarded);
              result.used_zone_map_guard = true;
            }
            if (zm->ValueCount() == 0) {
              set_null(f, NullState::kAlwaysNull, FactStrength::kGuarded);
              f.int_range = IntRange::Empty();
              f.double_range = DoubleRange::Empty();
              f.range_strength = FactStrength::kGuarded;
              result.used_zone_map_guard = true;
              if (inst.type == ValueType::kDate) {
                f.date_range_check_free = FactStrength::kGuarded;
                f.date_clamp_redundant = FactStrength::kGuarded;
              }
            } else if (IsIntegerLike(inst.type) && zm->Minimum() &&
                       zm->Maximum() && zm->Minimum()->type == inst.type &&
                       zm->Maximum()->type == inst.type &&
                       !zm->Minimum()->IsUnsigned() &&
                       !zm->Maximum()->IsUnsigned()) {
              const int64_t lo = zm->Minimum()->value.int_value;
              const int64_t hi = zm->Maximum()->value.int_value;
              if (lo <= hi) {
                const IntRange zm_range = IntRange::Bounded(lo, hi);
                if (f.bool_canonical == FactStrength::kProven) {
                  // Intersect with proven [0, 1]; never widen to e.g. [1, 5].
                  const IntRange inter =
                      IntRange::Intersect(f.int_range, zm_range);
                  if (inter != f.int_range) {
                    f.int_range = inter;
                    f.range_strength = FactStrength::kGuarded;
                    result.used_zone_map_guard = true;
                  }
                } else {
                  f.int_range = zm_range;
                  f.range_strength = FactStrength::kGuarded;
                  result.used_zone_map_guard = true;
                }
                if (inst.type == ValueType::kInt64 && lo >= 0 && hi <= 1) {
                  f.bool_canonical = JoinFactStrength(f.bool_canonical,
                                                      FactStrength::kGuarded);
                }
                if (inst.type == ValueType::kDate && lo >= kDateMinDays &&
                    hi <= kDateMaxDays) {
                  f.date_range_check_free = FactStrength::kGuarded;
                  f.date_clamp_redundant = FactStrength::kGuarded;
                }
              }
            } else if (inst.type == ValueType::kDouble && !zm->HasNan() &&
                       zm->Minimum() && zm->Maximum() &&
                       zm->Minimum()->type == ValueType::kDouble &&
                       zm->Maximum()->type == ValueType::kDouble) {
              const double raw_lo = zm->Minimum()->value.double_value;
              const double raw_hi = zm->Maximum()->value.double_value;
              if (std::isfinite(raw_lo) && std::isfinite(raw_hi) &&
                  raw_lo <= raw_hi) {
                // ZoneMap compares doubles with IEEE `<`/`>`, so widen zero
                // endpoints to [-0.0, +0.0] to preserve signed-zero soundness.
                const double lo = raw_lo == 0.0 ? -0.0 : raw_lo;
                const double hi = raw_hi == 0.0 ? 0.0 : raw_hi;
                f.double_range = DoubleRange::Finite(lo, hi);
                f.range_strength = FactStrength::kGuarded;
                result.used_zone_map_guard = true;
              }
            }
          }
        }
        break;
      }
      case Kind::kCheckBool: {
        const auto& lf = result.facts[inst.lhs];
        set_null(f, lf.null_state, lf.null_strength);
        f.bool_canonical = FactStrength::kProven;
        set_bool_range(f);
        f.unchecked = lf.null_state == NullState::kAlwaysNull
                          ? lf.null_strength
                          : lf.bool_canonical;
        set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
        break;
      }
      case Kind::kUnary: {
        const auto& lf = result.facts[inst.lhs];
        const Inst& li = program.code[inst.lhs];
        using enum UnaryOperation;
        if (inst.unary == kIsNull || inst.unary == kIsNotNull) {
          set_null(f, NullState::kNotNull, FactStrength::kProven);
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (inst.unary == kIsTrue || inst.unary == kIsNotTrue ||
                   inst.unary == kIsFalse || inst.unary == kIsNotFalse ||
                   inst.unary == kNot) {
          if (inst.unary == kNot) {
            set_null(f, lf.null_state, lf.null_strength);
          } else {
            set_null(f, NullState::kNotNull, FactStrength::kProven);
          }
          f.bool_canonical = FactStrength::kProven;
          set_bool_range(f);
          f.unchecked = LambScalar::Predicate(li) ? FactStrength::kProven
                                                  : lf.bool_canonical;
          set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
        } else if (inst.unary == kBitwiseNot) {
          set_null(f, lf.null_state, lf.null_strength);
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
          f.int_range =
              lf.int_range.is_empty
                  ? IntRange::Empty()
                  : IntRange::Bounded(~lf.int_range.hi, ~lf.int_range.lo);
          f.range_strength = lf.range_strength;
        } else if (inst.unary == kMinus) {
          set_null(f, lf.null_state, lf.null_strength);
          if (inst.type == ValueType::kInt64) {
            const auto checked = IntRange::Neg(lf.int_range);
            f.int_range = IntRange::FromChecked(checked);
            f.range_strength = f.int_range.IsFull() ? FactStrength::kProven
                                                    : lf.range_strength;
            if (checked.overflow_free) {
              f.unchecked = lf.range_strength;
            }
            set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
          } else if (inst.type == ValueType::kDouble) {
            f.double_range = DoubleRange::Neg(lf.double_range);
            f.range_strength = lf.range_strength;
            f.unchecked = FactStrength::kProven;
            set_err(f, lf.error_state, lf.error_strength);
          } else {
            set_err(f, JoinErrorState(lf.error_state, ErrorState::kMayFatal),
                    FactStrength::kNone);
          }
        }
        break;
      }
      case Kind::kBinary: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        const Inst& li = program.code[inst.lhs];
        const Inst& ri = program.code[inst.rhs];
        const auto [child_err, child_err_s] =
            JoinErrorWithStrength(lf.error_state, lf.error_strength,
                                  rf.error_state, rf.error_strength);
        auto apply_strict_null = [&]() noexcept {
          const auto [ns, s] = StrictNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, s);
        };

        if (LambScalar::IsComparisonPredicate(inst.op)) {
          f.bool_canonical = FactStrength::kProven;
          if (LambScalar::IsDistinct(inst.op)) {
            set_null(f, NullState::kNotNull, FactStrength::kProven);
          } else {
            apply_strict_null();
          }
          set_bool_range(f);
          f.unchecked =
              meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
          if (meta[i].HasFatal()) {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          } else {
            set_err(f, child_err, child_err_s);
          }
          if ((inst.op == BinaryOperation::kEquals ||
               inst.op == BinaryOperation::kNotEquals) &&
              LambScalar::SliceInput(li.type) &&
              LambScalar::SliceInput(ri.type) && ri.kind == Kind::kImm &&
              ri.rhs <= 16) {
            add_const_spec(static_cast<uint32_t>(i),
                           ConstSpecializeHint::Kind::kFixedLenCmp, ri.rhs);
          }
        } else if (LambScalar::IsLogical(inst.op)) {
          f.bool_canonical = FactStrength::kProven;
          const auto [ns, ns_s] = JoinNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, ns_s);
          set_bool_range(f);
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
          // E4: detect `x >= lo && x <= hi` on integer/date/time values.
          if (inst.op == BinaryOperation::kAnd) {
            auto same_value = [&](uint32_t a, uint32_t b) noexcept {
              if (a == b) return true;
              const Inst& ia = program.code[a];
              const Inst& ib = program.code[b];
              if (ia.kind != Kind::kInput || ib.kind != Kind::kInput ||
                  ia.type != ib.type || ia.predicate_result ||
                  ib.predicate_result)
                return false;
              if (ia.lhs == ib.lhs) return true;
              return ia.lhs < options.input_columns.size() &&
                     ib.lhs < options.input_columns.size() &&
                     options.input_columns[ia.lhs] ==
                         options.input_columns[ib.lhs];
            };
            const auto lb = ExtractInclusiveRangeBound(program, meta, inst.lhs);
            const auto rb = ExtractInclusiveRangeBound(program, meta, inst.rhs);
            if (lb && rb && same_value(lb->value_id, rb->value_id) &&
                lb->is_lower != rb->is_lower) {
              const uint32_t lo_id = lb->is_lower ? lb->bound_id : rb->bound_id;
              const uint32_t hi_id = lb->is_lower ? rb->bound_id : lb->bound_id;
              f.in_range_match = true;
              result.in_range_hints.push_back(InRangeHint{
                  static_cast<uint32_t>(i), lb->value_id, lo_id, hi_id});
              ++result.stats.in_range_detected;
            }
          }
        } else if (inst.op == BinaryOperation::kXor) {
          f.bool_canonical = FactStrength::kProven;
          apply_strict_null();
          set_bool_range(f);
          const bool l_ok = LambScalar::Predicate(li) ||
                            lf.bool_canonical != FactStrength::kNone;
          const bool r_ok = LambScalar::Predicate(ri) ||
                            rf.bool_canonical != FactStrength::kNone;
          if (l_ok && r_ok) {
            const FactStrength ls = LambScalar::Predicate(li)
                                        ? FactStrength::kProven
                                        : lf.bool_canonical;
            const FactStrength rs = LambScalar::Predicate(ri)
                                        ? FactStrength::kProven
                                        : rf.bool_canonical;
            f.unchecked = MeetFactStrength(ls, rs);
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
        } else if (inst.type == ValueType::kDate &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract)) {
          apply_strict_null();
          const auto checked = inst.op == BinaryOperation::kAdd
                                   ? IntRange::Add(lf.int_range, rf.int_range)
                                   : IntRange::Sub(lf.int_range, rf.int_range);
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, lf.range_strength, rf.int_range.is_empty,
              rf.range_strength);
          f.range_strength = f.int_range.IsFull() ? FactStrength::kProven : s;
          // Preserve `outside` DATE error detection unless both i64 overflow
          // AND [kDateMinDays, kDateMaxDays] bounds are proven/guarded.
          if (checked.overflow_free &&
              f.int_range.Within(kDateMinDays, kDateMaxDays)) {
            f.unchecked = s;
            f.date_range_check_free = s;
            f.date_clamp_redundant = s;
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
        } else if (inst.type == ValueType::kInt64 && IsIntegerLike(li.type) &&
                   IsIntegerLike(ri.type) &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract ||
                    inst.op == BinaryOperation::kMultiply ||
                    inst.op == BinaryOperation::kModulo ||
                    inst.op == BinaryOperation::kShiftLeft ||
                    inst.op == BinaryOperation::kShiftRight)) {
          apply_strict_null();
          if (inst.op == BinaryOperation::kShiftLeft ||
              inst.op == BinaryOperation::kShiftRight) {
            if (auto rv = Int64ImmValue(program, inst.rhs);
                rv && *rv >= 0 && *rv < 64) {
              f.unchecked = FactStrength::kProven;
              set_err(f, child_err, child_err_s);
              add_const_spec(static_cast<uint32_t>(i),
                             ConstSpecializeHint::Kind::kShiftWidth,
                             static_cast<uint64_t>(*rv));
            } else {
              set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
                      FactStrength::kNone);
            }
            break;
          }
          CheckedIntRange checked;
          if (inst.op == BinaryOperation::kAdd) {
            checked = IntRange::Add(lf.int_range, rf.int_range);
          } else if (inst.op == BinaryOperation::kSubtract) {
            checked = IntRange::Sub(lf.int_range, rf.int_range);
          } else if (inst.op == BinaryOperation::kMultiply) {
            checked = IntRange::Mul(lf.int_range, rf.int_range);
          } else {
            checked = IntRange::Mod(lf.int_range, rf.int_range);
          }
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, lf.range_strength, rf.int_range.is_empty,
              rf.range_strength);
          f.range_strength = f.int_range.IsFull() ? FactStrength::kProven : s;
          if (checked.overflow_free) {
            f.unchecked = s;
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
          if (li.type == ValueType::kInt64 && ri.type == ValueType::kInt64) {
            if (inst.op == BinaryOperation::kMultiply) {
              if (auto rv = Int64ImmValue(program, inst.rhs))
                f.pow2_shift = PositivePow2Shift(*rv);
              if (f.pow2_shift == ScalarInstFacts::kNoPow2Shift) {
                if (auto lv = Int64ImmValue(program, inst.lhs))
                  f.pow2_shift = PositivePow2Shift(*lv);
              }
            } else if (inst.op == BinaryOperation::kModulo) {
              if (auto rv = Int64ImmValue(program, inst.rhs)) {
                f.pow2_shift = PositivePow2Shift(*rv);
              }
            }
          }
        } else if (inst.type == ValueType::kDouble &&
                   (li.type == ValueType::kDouble ||
                    li.type == ValueType::kInt64) &&
                   (ri.type == ValueType::kDouble ||
                    ri.type == ValueType::kInt64) &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract ||
                    inst.op == BinaryOperation::kMultiply ||
                    inst.op == BinaryOperation::kDivide)) {
          apply_strict_null();
          const DoubleRange lr = li.type == ValueType::kDouble
                                     ? lf.double_range
                                     : DoubleRange::FromIntRange(lf.int_range);
          const DoubleRange rr = ri.type == ValueType::kDouble
                                     ? rf.double_range
                                     : DoubleRange::FromIntRange(rf.int_range);
          CheckedDoubleRange checked;
          if (inst.op == BinaryOperation::kAdd) {
            checked = DoubleRange::Add(lr, rr);
          } else if (inst.op == BinaryOperation::kSubtract) {
            checked = DoubleRange::Sub(lr, rr);
          } else if (inst.op == BinaryOperation::kMultiply) {
            checked = DoubleRange::Mul(lr, rr);
          } else {
            checked = DoubleRange::Div(lr, rr);
          }
          f.double_range = DoubleRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lr.is_empty, lf.range_strength, rr.is_empty, rf.range_strength);
          f.range_strength =
              f.double_range == DoubleRange::Full() ? FactStrength::kProven : s;
          if (checked.overflow_free) {
            f.unchecked = s;
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
        } else {
          apply_strict_null();
          set_err(f,
                  meta[i].HasFatal()
                      ? ErrorState::kMayFatal
                      : JoinErrorState(child_err, ErrorState::kMaySqlError),
                  FactStrength::kNone);
        }
        break;
      }
      case Kind::kCallBuiltin: {
        ErrorState child_err = ErrorState::kNever;
        FactStrength child_err_s = FactStrength::kProven;
        for (uint8_t a = 0; a < inst.arity; ++a) {
          const auto& af = result.facts[program.CallArg(i, a)];
          std::tie(child_err, child_err_s) = JoinErrorWithStrength(
              child_err, child_err_s, af.error_state, af.error_strength);
        }
        if (LambScalar::Predicate(inst)) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
        }
        // G6: propagate strict nullability from the canonical OpTraits table.
        // `null_strict && !non_null_on_non_null` (e.g. SAFE_*) may only
        // propagate kAlwaysNull, never kNotNull.
        const OpTraits traits = GetScalarFunctionTraits(inst.builtin);
        if (traits.null_strict && inst.arity >= 1) {
          const auto& f0 = result.facts[program.CallArg(i, 0)];
          NullState ns = f0.null_state;
          FactStrength ns_s = f0.null_strength;
          for (uint8_t a = 1; a < inst.arity; ++a) {
            const auto& af = result.facts[program.CallArg(i, a)];
            std::tie(ns, ns_s) = StrictNullWithStrength(ns, ns_s, af.null_state,
                                                        af.null_strength);
          }
          if (traits.non_null_on_non_null || ns == NullState::kAlwaysNull) {
            set_null(f, ns, ns_s);
          }
        }
        using enum ScalarFunctionId;
        const bool is_safe_arith =
            inst.builtin == kSafeAdd || inst.builtin == kSafeSubtract ||
            inst.builtin == kSafeMultiply || inst.builtin == kSafeDivide ||
            inst.builtin == kSafeNegate;
        if (is_safe_arith && !meta[i].HasFatal()) {
          f.error_suppressed = true;
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
          ++result.stats.errors_suppressed;
          break;
        }
        if (inst.builtin == kBitCount && inst.arity == 1 &&
            inst.type == ValueType::kInt64 &&
            program.code[inst.lhs].type == ValueType::kInt64) {
          const auto& lf = result.facts[inst.lhs];
          set_null(f, lf.null_state, lf.null_strength);
          if (lf.null_state == NullState::kAlwaysNull) {
            f.int_range = IntRange::Empty();
            f.range_strength = lf.null_strength;
          } else {
            f.int_range = IntRange::Bounded(0, 64);
            f.range_strength = FactStrength::kProven;
          }
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
          break;
        }
        if (inst.builtin == kAbs && inst.arity == 1) {
          const auto& lf = result.facts[inst.lhs];
          set_null(f, lf.null_state, lf.null_strength);
          if (inst.type == ValueType::kInt64) {
            const auto checked = IntRange::Abs(lf.int_range);
            f.int_range = IntRange::FromChecked(checked);
            f.range_strength = f.int_range.IsFull() ? FactStrength::kProven
                                                    : lf.range_strength;
            if (checked.overflow_free) {
              f.unchecked = lf.range_strength;
            }
            set_checked_err(f, child_err, child_err_s, f.unchecked);
            break;
          }
          if (inst.type == ValueType::kDouble) {
            f.double_range = DoubleRange::Abs(lf.double_range);
            f.range_strength = lf.range_strength;
            f.unchecked = FactStrength::kProven;
            set_err(f, child_err, child_err_s);
            break;
          }
        }
        if ((inst.builtin == kDiv || inst.builtin == kMod) && inst.arity == 2 &&
            inst.type == ValueType::kInt64) {
          const auto& lf = result.facts[inst.lhs];
          const auto& rf = result.facts[inst.rhs];
          const auto [ns, ns_s] = StrictNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, ns_s);
          const auto checked = inst.builtin == kDiv
                                   ? IntRange::Div(lf.int_range, rf.int_range)
                                   : IntRange::Mod(lf.int_range, rf.int_range);
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, lf.range_strength, rf.int_range.is_empty,
              rf.range_strength);
          f.range_strength = f.int_range.IsFull() ? FactStrength::kProven : s;
          if (checked.overflow_free) {
            f.unchecked = s;
          }
          set_checked_err(f, child_err, child_err_s, f.unchecked);
          if (auto rv = Int64ImmValue(program, inst.rhs)) {
            f.pow2_shift = PositivePow2Shift(*rv);
          }
          break;
        }
        if ((inst.builtin == kInternalShiftLeft ||
             inst.builtin == kInternalShiftRight) &&
            inst.arity == 2 && inst.type == ValueType::kInt64) {
          if (auto rv = Int64ImmValue(program, inst.rhs);
              rv && *rv >= 0 && *rv < 64) {
            f.unchecked = FactStrength::kProven;
            set_err(f, child_err, child_err_s);
            add_const_spec(static_cast<uint32_t>(i),
                           ConstSpecializeHint::Kind::kShiftWidth,
                           static_cast<uint64_t>(*rv));
          } else {
            set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
                    FactStrength::kNone);
          }
          break;
        }
        if (meta[i].HasFatal()) {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        } else if (!meta[i].MayError()) {
          f.unchecked = FactStrength::kProven;
          set_err(f, child_err, child_err_s);
        } else {
          set_err(f, JoinErrorState(child_err, ErrorState::kMaySqlError),
                  FactStrength::kNone);
        }
        break;
      }
      case Kind::kIsError: {
        const auto& lf = result.facts[inst.lhs];
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Bounded(0, 1);
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kProven;
        if (lf.error_state == ErrorState::kMaySqlError) {
          f.error_suppressed = true;
          ++result.stats.errors_suppressed;
        }
        // Fatal errors are never caught by ISERROR; catchable SQL errors are
        // suppressed statically (kProven).
        set_err(f,
                lf.error_state == ErrorState::kMayFatal ? ErrorState::kMayFatal
                                                        : ErrorState::kNever,
                FactStrength::kProven);
        break;
      }
      case Kind::kNullIfError: {
        const auto& lf = result.facts[inst.lhs];
        f.unchecked = FactStrength::kProven;
        f.int_range = lf.int_range;
        f.double_range = lf.double_range;
        f.bool_canonical = lf.bool_canonical;
        f.date_range_check_free = lf.date_range_check_free;
        f.date_clamp_redundant = lf.date_clamp_redundant;
        f.range_strength = lf.range_strength;
        if (lf.error_state == ErrorState::kNever) {
          set_null(f, lf.null_state,
                   MeetFactStrength(lf.null_strength, lf.error_strength));
        } else {
          set_null(f, NullState::kMayNull, FactStrength::kNone);
        }
        if (lf.error_state == ErrorState::kMaySqlError) {
          f.error_suppressed = true;
          ++result.stats.errors_suppressed;
        }
        set_err(f,
                lf.error_state == ErrorState::kMayFatal ? ErrorState::kMayFatal
                                                        : ErrorState::kNever,
                FactStrength::kProven);
        break;
      }
      case Kind::kIfError: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.unchecked = FactStrength::kProven;
        if (lf.error_state == ErrorState::kNever) {
          // Dropping the recovery arm depends on `lf.error_strength`; meet it
          // into every narrowed fact so a guarded proof cannot be laundered to
          // kProven.
          const FactStrength guard_s = lf.error_strength;
          set_null(f, lf.null_state,
                   MeetFactStrength(lf.null_strength, guard_s));
          f.int_range = lf.int_range;
          f.double_range = lf.double_range;
          f.bool_canonical = MeetFactStrength(lf.bool_canonical, guard_s);
          f.date_clamp_redundant =
              MeetFactStrength(lf.date_clamp_redundant, guard_s);
          f.range_strength = MeetFactStrength(lf.range_strength, guard_s);
          // Keep `error_state != kMayFatal` strictly kProven so downstream
          // kIsError/kNullIfError/kIfError cannot launder a guarded-away fatal
          // recovery arm into (kNever, kProven).
          if (guard_s != FactStrength::kProven &&
              rf.error_state == ErrorState::kMayFatal) {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          } else {
            set_err(f, ErrorState::kNever, guard_s);
          }
        } else {
          const auto [ns, ns_s] = JoinNullWithStrength(
              lf.null_state, lf.null_strength, rf.null_state, rf.null_strength);
          set_null(f, ns, ns_s);
          f.int_range = IntRange::Union(lf.int_range, rf.int_range);
          f.double_range = DoubleRange::Union(lf.double_range, rf.double_range);
          f.bool_canonical =
              MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          f.date_clamp_redundant = MeetFactStrength(lf.date_clamp_redundant,
                                                    rf.date_clamp_redundant);
          f.range_strength =
              MeetFactStrength(lf.range_strength, rf.range_strength);
          if (lf.error_state == ErrorState::kMaySqlError) {
            f.error_suppressed = true;
            ++result.stats.errors_suppressed;
            set_err(f, rf.error_state, rf.error_strength);
          } else {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          }
        }
        break;
      }
      case Kind::kSafeCast: {
        const auto& lf = result.facts[inst.lhs];
        if (!meta[i].HasFatal()) {
          f.error_suppressed = true;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
          ++result.stats.errors_suppressed;
        } else {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        }
        if (inst.predicate_result) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.range_strength = FactStrength::kProven;
        }
        break;
      }
      case Kind::kCast:
      case Kind::kPromoteNumeric: {
        const auto& lf = result.facts[inst.lhs];
        const Inst& li = program.code[inst.lhs];
        set_null(f, lf.null_state, lf.null_strength);
        if (meta[i].HasFatal()) {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        } else if (li.type == ValueType::kDate &&
                   inst.type == ValueType::kInt64) {
          f.int_range = lf.int_range;
          f.range_strength = lf.range_strength;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (li.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDouble) {
          f.double_range = DoubleRange::FromIntRange(lf.int_range);
          f.range_strength = lf.range_strength;
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (li.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDate && !inst.predicate_result) {
          f.int_range = lf.int_range;
          f.range_strength = lf.range_strength;
          if (lf.int_range.Within(kCastDateMinDays, kDateMaxDays)) {
            f.unchecked = lf.range_strength;
            f.date_range_check_free = lf.range_strength;
            f.date_clamp_redundant = lf.range_strength;
          }
          set_checked_err(f, lf.error_state, lf.error_strength, f.unchecked);
        } else if (inst.predicate_result) {
          f.bool_canonical = FactStrength::kProven;
          set_bool_range(f);
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else if (LambScalar::Predicate(li) &&
                   inst.type == ValueType::kInt64) {
          set_bool_range(f);
          f.unchecked = FactStrength::kProven;
          set_err(f, lf.error_state, lf.error_strength);
        } else {
          set_err(f, JoinErrorState(lf.error_state, ErrorState::kMaySqlError),
                  FactStrength::kNone);
        }
        break;
      }
      case Kind::kSelect: {
        const auto& cf = result.facts[inst.lhs];
        const uint32_t ti = program.SelectThen(i);
        const uint32_t ei = program.SelectElse(i);
        const auto& tf = result.facts[ti];
        const auto& ef = result.facts[ei];
        const auto [ns, ns_s] = JoinNullWithStrength(
            tf.null_state, tf.null_strength, ef.null_state, ef.null_strength);
        set_null(f, ns, ns_s);
        f.int_range = IntRange::Union(tf.int_range, ef.int_range);
        f.double_range = DoubleRange::Union(tf.double_range, ef.double_range);
        f.bool_canonical =
            MeetFactStrength(tf.bool_canonical, ef.bool_canonical);
        f.date_clamp_redundant =
            MeetFactStrength(tf.date_clamp_redundant, ef.date_clamp_redundant);
        f.range_strength =
            MeetFactStrength(tf.range_strength, ef.range_strength);
        f.unchecked = FactStrength::kProven;
        const auto [arm_e, arm_es] =
            JoinErrorWithStrength(tf.error_state, tf.error_strength,
                                  ef.error_state, ef.error_strength);
        const auto [all_e, all_es] = JoinErrorWithStrength(
            cf.error_state, cf.error_strength, arm_e, arm_es);
        set_err(f, all_e, all_es);
        break;
      }
      case Kind::kCoalesce: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.unchecked = FactStrength::kProven;
        if (lf.null_state == NullState::kNotNull) {
          // Dropping the fallback arm depends on `lf.null_strength`; meet it
          // into every narrowed fact to prevent kGuarded -> kProven laundering.
          const FactStrength guard_s = lf.null_strength;
          set_null(f, NullState::kNotNull, guard_s);
          f.int_range = lf.int_range;
          f.double_range = lf.double_range;
          f.bool_canonical = MeetFactStrength(lf.bool_canonical, guard_s);
          f.date_clamp_redundant =
              MeetFactStrength(lf.date_clamp_redundant, guard_s);
          f.range_strength = MeetFactStrength(lf.range_strength, guard_s);
          // Keep `error_state != kMayFatal` strictly kProven so downstream
          // kIsError/kNullIfError/kIfError cannot launder a guarded-away fatal
          // fallback arm into (kNever, kProven).
          if (guard_s != FactStrength::kProven &&
              rf.error_state == ErrorState::kMayFatal) {
            set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
          } else {
            set_err(f, lf.error_state,
                    MeetFactStrength(lf.error_strength, guard_s));
          }
        } else {
          if (rf.null_state == NullState::kNotNull) {
            set_null(f, NullState::kNotNull, rf.null_strength);
          } else {
            const auto [ns, ns_s] =
                JoinNullWithStrength(lf.null_state, lf.null_strength,
                                     rf.null_state, rf.null_strength);
            set_null(f, ns, ns_s);
          }
          f.int_range = IntRange::Union(lf.int_range, rf.int_range);
          f.double_range = DoubleRange::Union(lf.double_range, rf.double_range);
          f.bool_canonical =
              MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          f.date_clamp_redundant = MeetFactStrength(lf.date_clamp_redundant,
                                                    rf.date_clamp_redundant);
          f.range_strength =
              MeetFactStrength(lf.range_strength, rf.range_strength);
          const auto [ce, ces] =
              JoinErrorWithStrength(lf.error_state, lf.error_strength,
                                    rf.error_state, rf.error_strength);
          set_err(f, ce, ces);
        }
        break;
      }
      case Kind::kNullIf: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        if (lf.null_state == NullState::kAlwaysNull) {
          set_null(f, NullState::kAlwaysNull, lf.null_strength);
        } else {
          set_null(f, NullState::kMayNull, FactStrength::kNone);
        }
        f.int_range = lf.int_range;
        f.double_range = lf.double_range;
        f.bool_canonical = lf.bool_canonical;
        f.date_clamp_redundant = lf.date_clamp_redundant;
        f.range_strength = lf.range_strength;
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        if (meta[i].HasFatal()) {
          set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        } else {
          const auto [ce, ces] =
              JoinErrorWithStrength(lf.error_state, lf.error_strength,
                                    rf.error_state, rf.error_strength);
          set_err(f, ce, ces);
        }
        break;
      }
      case Kind::kEmptyIn: {
        const auto& lf = result.facts[inst.lhs];
        set_null(f, NullState::kNotNull, FactStrength::kProven);
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Singleton(0);
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kProven;
        set_err(f, lf.error_state, lf.error_strength);
        break;
      }
      case Kind::kInSet: {
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Bounded(0, 1);
        f.range_strength = FactStrength::kProven;
        f.unchecked = FactStrength::kNone;
        set_err(f, ErrorState::kMayFatal, FactStrength::kNone);
        break;
      }
    }

    if (IsIntegerLike(inst.type)) {
      f.narrow_signed_bits = f.int_range.MinSignedBits();
      if (f.narrow_signed_bits > 0 && f.narrow_signed_bits < 64)
        ++result.stats.narrowed_ints;
    }
    if (f.pow2_shift != ScalarInstFacts::kNoPow2Shift)
      ++result.stats.pow2_hints;
    if (f.bool_canonical != FactStrength::kNone)
      ++result.stats.bool_canonical_marked;
    if (f.date_clamp_redundant != FactStrength::kNone)
      ++result.stats.date_clamps_redundant;
    if (meta[i].MayError() ||
        (inst.kind == Kind::kBinary && inst.type == ValueType::kDate)) {
      if (f.unchecked == FactStrength::kProven)
        ++result.stats.unchecked_proven;
      else if (f.unchecked == FactStrength::kGuarded)
        ++result.stats.unchecked_guarded;
    }
  }

  // Track whether any instruction guarded by mask node `m` can raise an error
  // (needed so `kAndRight` only stays TRUE-only when the guarded RHS is pure).
  std::vector<uint8_t> mask_has_error(n + 1, 0);
  if (!program.masks.empty()) {
    for (size_t i = n; i-- > 0;) {
      if (!meta[i].IsLive()) continue;
      const uint32_t m = program.MaskOf(i);
      if (result.facts[i].error_state != ErrorState::kNever)
        mask_has_error[m] = 1;
      if (program.code[i].kind == Kind::kMask && mask_has_error[i + 1] != 0)
        mask_has_error[m] = 1;
    }
  }

  // Backward pass: E1 TRUE-only demand. An instruction is marked `true_only`
  // iff every live consumer observes only `!null && bits != 0`.
  std::vector<uint8_t> has_use(n, 0);
  std::vector<uint8_t> needs_3vl(n, 0);
  if (program.outputs.empty()) {
    has_use[n - 1] = 1;
    if (!(options.root_true_only && program.IsPredicate()))
      needs_3vl[n - 1] = 1;
  } else {
    for (const uint32_t root : program.outputs) {
      has_use[root] = 1;
      needs_3vl[root] = 1;
    }
  }
  for (size_t i = n; i-- > 0;) {
    if (!meta[i].IsLive()) continue;
    const Inst& inst = program.code[i];
    const bool i_true_only =
        has_use[i] != 0 && needs_3vl[i] == 0 && LambScalar::Predicate(inst);
    if (i_true_only) {
      result.facts[i].true_only = true;
      ++result.stats.true_only_marked;
    }
    switch (inst.kind) {
      case Kind::kMask: {
        has_use[inst.lhs] = 1;
        const MaskOp mop = inst.GetMaskOp();
        if (mop == MaskOp::kIsTrue || mop == MaskOp::kIsNotTrue ||
            mop == MaskOp::kOrRight || mop == MaskOp::kOnOk ||
            mop == MaskOp::kOnError) {
          break;
        }
        if (mop == MaskOp::kAndRight && mask_has_error[i + 1] == 0) break;
        needs_3vl[inst.lhs] = 1;
        break;
      }
      case Kind::kSelect: {
        has_use[inst.lhs] = 1;
        const uint32_t ti = program.SelectThen(i);
        const uint32_t ei = program.SelectElse(i);
        has_use[ti] = 1;
        has_use[ei] = 1;
        if (!i_true_only) {
          needs_3vl[ti] = 1;
          needs_3vl[ei] = 1;
        }
        break;
      }
      case Kind::kUnary:
        has_use[inst.lhs] = 1;
        if (inst.unary != UnaryOperation::kIsTrue &&
            inst.unary != UnaryOperation::kIsNotTrue) {
          needs_3vl[inst.lhs] = 1;
        }
        break;
      case Kind::kBinary:
        has_use[inst.lhs] = 1;
        has_use[inst.rhs] = 1;
        if (i_true_only && inst.op == BinaryOperation::kAnd) {
          if (result.facts[inst.rhs].error_state != ErrorState::kNever)
            needs_3vl[inst.lhs] = 1;
        } else if (!(i_true_only && inst.op == BinaryOperation::kOr)) {
          needs_3vl[inst.lhs] = 1;
          needs_3vl[inst.rhs] = 1;
        }
        break;
      default:
        program.ForEachOperand(static_cast<uint32_t>(i),
                               [&](uint32_t child, LambScalar::Mask) {
                                 has_use[child] = 1;
                                 needs_3vl[child] = 1;
                               });
        break;
    }
  }

  // E3: under kPermissiveConj, a catchable SQL error on a single-use conjunct
  // of a `true_only` AND may be masked on lanes where its non-fatal sibling is
  // FALSE/NULL. Never mark non-`true_only` ANDs (where NULL vs FALSE/error is
  // observable) or shared DAG nodes consumed elsewhere.
  if (options.regime == ErrorRegime::kPermissiveConj) {
    std::vector<uint32_t> live_uses(n, 0);
    if (program.outputs.empty()) {
      ++live_uses[n - 1];
    } else {
      for (const uint32_t root : program.outputs) ++live_uses[root];
    }
    for (size_t i = 0; i < n; ++i) {
      if (!meta[i].IsLive()) continue;
      program.ForEachOperand(
          static_cast<uint32_t>(i),
          [&](uint32_t child, LambScalar::Mask) { ++live_uses[child]; });
    }
    for (size_t i = 0; i < n; ++i) {
      if (!meta[i].IsLive() || !result.facts[i].true_only) continue;
      const Inst& inst = program.code[i];
      if (inst.kind != Kind::kBinary || inst.op != BinaryOperation::kAnd)
        continue;
      const auto& lf = result.facts[inst.lhs];
      const auto& rf = result.facts[inst.rhs];
      if (live_uses[inst.lhs] == 1 &&
          lf.error_state == ErrorState::kMaySqlError &&
          rf.error_state != ErrorState::kMayFatal) {
        result.facts[inst.lhs].permissive_conj_maskable = true;
      }
      if (live_uses[inst.rhs] == 1 &&
          rf.error_state == ErrorState::kMaySqlError &&
          lf.error_state != ErrorState::kMayFatal) {
        result.facts[inst.rhs].permissive_conj_maskable = true;
      }
    }
  }

  // E7a: detect pure simple CASE chains on non-predicate INT64 keys with
  // 2..16 branches spanning <= 16 integer values. Skip inner chain links so
  // only the root kSelect receives a CaseLutHint.
  auto parse_case_eq = [&](uint32_t cmp_id, uint32_t* key_out,
                           int64_t* imm_out) noexcept -> bool {
    const Inst& ci = program.code[cmp_id];
    if (ci.kind != Kind::kBinary || ci.op != BinaryOperation::kEquals)
      return false;
    const Inst& li = program.code[ci.lhs];
    const Inst& ri = program.code[ci.rhs];
    if (li.type != ValueType::kInt64 || ri.type != ValueType::kInt64 ||
        LambScalar::Predicate(li) || LambScalar::Predicate(ri))
      return false;
    if (ri.kind == Kind::kImm && li.kind != Kind::kImm) {
      *key_out = ci.lhs;
      *imm_out = program.imm_words[ri.lhs];
      return true;
    }
    if (li.kind == Kind::kImm && ri.kind != Kind::kImm) {
      *key_out = ci.rhs;
      *imm_out = program.imm_words[li.lhs];
      return true;
    }
    return false;
  };
  auto parse_pure_int_leaf = [&](uint32_t leaf_id, int64_t* val_out,
                                 bool* null_out) noexcept -> bool {
    const Inst& li = program.code[leaf_id];
    if (li.type != ValueType::kInt64 || LambScalar::Predicate(li)) return false;
    if (li.kind == Kind::kNull) {
      *val_out = 0;
      *null_out = true;
      return true;
    }
    if (li.kind == Kind::kImm) {
      *val_out = program.imm_words[li.lhs];
      *null_out = false;
      return true;
    }
    return false;
  };
  std::unordered_set<uint32_t> inner_case_links;
  for (size_t i = n; i-- > 0;) {
    if (!meta[i].IsLive()) continue;
    const Inst& root = program.code[i];
    if (root.kind != Kind::kSelect || root.type != ValueType::kInt64 ||
        LambScalar::Predicate(root) ||
        inner_case_links.contains(static_cast<uint32_t>(i)))
      continue;
    struct CaseArm {
      int64_t key{};
      int64_t val{};
      bool is_null{};
    };
    std::array<CaseArm, 16> arms{};
    size_t arm_count = 0;
    uint32_t key_id = UINT32_MAX;
    uint32_t cur = static_cast<uint32_t>(i);
    int64_t else_val = 0;
    bool else_is_null = false;
    bool ok = true;
    int64_t min_k = 0;
    int64_t max_k = 0;
    while (true) {
      if (arm_count >= 16) {
        ok = false;
        break;
      }
      const Inst& si = program.code[cur];
      if (si.kind != Kind::kSelect || si.type != ValueType::kInt64 ||
          LambScalar::Predicate(si)) {
        ok = false;
        break;
      }
      uint32_t this_key = 0;
      int64_t k_val = 0;
      int64_t then_val = 0;
      bool then_null = false;
      if (!parse_case_eq(si.lhs, &this_key, &k_val) ||
          !parse_pure_int_leaf(program.SelectThen(cur), &then_val,
                               &then_null)) {
        ok = false;
        break;
      }
      if (arm_count == 0) {
        key_id = this_key;
        min_k = max_k = k_val;
      } else {
        if (this_key != key_id) {
          ok = false;
          break;
        }
        min_k = std::min(min_k, k_val);
        max_k = std::max(max_k, k_val);
        if (static_cast<platform::UInt128>(max_k) -
                static_cast<platform::UInt128>(min_k) >=
            16U) {
          ok = false;
          break;
        }
      }
      arms[arm_count++] = CaseArm{k_val, then_val, then_null};
      const uint32_t el = program.SelectElse(cur);
      if (parse_pure_int_leaf(el, &else_val, &else_is_null)) {
        break;
      }
      if (program.code[el].kind == Kind::kSelect) {
        inner_case_links.insert(el);
        cur = el;
        continue;
      }
      ok = false;
      break;
    }
    if (!ok || arm_count < 2) continue;
    // Key must dominate all arms (already guaranteed by SSA order) and
    // must not introduce extra masked evaluation differences.
    if (program.MaskOf(key_id) != program.MaskOf(i)) continue;
    CaseLutHint hint;
    hint.root_select_id = static_cast<uint32_t>(i);
    hint.key_id = key_id;
    hint.base = min_k;
    hint.span = static_cast<uint8_t>(static_cast<uint64_t>(max_k) -
                                     static_cast<uint64_t>(min_k) + 1U);
    hint.else_val = else_val;
    hint.else_is_null = else_is_null;
    hint.values.fill(else_val);
    hint.null_mask = 0;
    uint16_t seen = 0;
    for (size_t a = 0; a < arm_count; ++a) {
      const auto slot = static_cast<uint8_t>(
          static_cast<uint64_t>(arms[a].key) - static_cast<uint64_t>(min_k));
      const uint16_t bit = static_cast<uint16_t>(uint16_t{1} << slot);
      if ((seen & bit) != 0) continue;  // First match wins.
      seen |= bit;
      hint.values[slot] = arms[a].val;
      if (arms[a].is_null) {
        hint.null_mask |= bit;
      }
    }
    if (else_is_null) {
      for (uint8_t s = 0; s < hint.span; ++s) {
        const uint16_t bit = static_cast<uint16_t>(uint16_t{1} << s);
        if ((seen & bit) == 0) hint.null_mask |= bit;
      }
    }
    bool all_byte = else_is_null || (else_val >= 0 && else_val <= 255);
    for (uint8_t s = 0; s < hint.span && all_byte; ++s) {
      if ((hint.null_mask & (uint16_t{1} << s)) != 0) continue;
      all_byte = hint.values[s] >= 0 && hint.values[s] <= 255;
    }
    hint.all_byte_values = all_byte;
    result.case_lut_hints.push_back(hint);
    ++result.stats.case_luts_detected;
  }

  bool all_ok = true;
  for (size_t i = 0; i < n; ++i) {
    if (!meta[i].IsLive()) continue;
    const Inst& inst = program.code[i];
    if (meta[i].HasFatal() ||
        (meta[i].MayError() &&
         result.facts[i].unchecked == FactStrength::kNone) ||
        (inst.kind == Kind::kBinary && inst.type == ValueType::kDate &&
         result.facts[i].date_range_check_free == FactStrength::kNone)) {
      all_ok = false;
      break;
    }
  }
  result.all_unchecked = all_ok;
  return result;
}

bool ProveOverflowFree(const LambScalar& program,
                       const StageInputGuards& guards, ErrorRegime regime) {
  StageOptOptions opts;
  opts.regime = regime;
  return AnalyzeImpl(program, opts, guards, StageOptStats{}).all_unchecked;
}

}  // namespace

StageOptResult AnalyzeLambScalar(const LambScalar& program,
                                 const StageOptOptions& options,
                                 const StageInputGuards& guards) {
  return AnalyzeImpl(program, options, guards, StageOptStats{});
}

StageOptStats RewriteLambScalar(LambScalar& program,
                                const StageOptOptions& options) {
  StageOptStats stats;
  if (!program.Valid()) return stats;
  stats.commuted = CanonicalizeCommutative(program);
  RunMaskedGvnAndDce(program, options, stats);
  return stats;
}

std::optional<AffineAggFactor> TryFactorAffineSum(
    const LambScalar& program, const StageInputGuards& guards) {
  if (!program.Valid() || !program.outputs.empty()) return std::nullopt;
  const uint32_t root = static_cast<uint32_t>(program.code.size() - 1);
  if (program.code[root].type != ValueType::kInt64 ||
      LambScalar::Predicate(program.code[root]))
    return std::nullopt;

  auto match_mul = [&](uint32_t id, uint32_t* x_id, int64_t* a_out) -> bool {
    const Inst& inst = program.code[id];
    if (inst.kind != Kind::kBinary || inst.op != BinaryOperation::kMultiply ||
        inst.type != ValueType::kInt64)
      return false;
    const Inst& li = program.code[inst.lhs];
    const Inst& ri = program.code[inst.rhs];
    if (li.type != ValueType::kInt64 || ri.type != ValueType::kInt64 ||
        LambScalar::Predicate(li) || LambScalar::Predicate(ri))
      return false;
    if (li.kind == Kind::kInput && ri.kind == Kind::kImm) {
      *x_id = inst.lhs;
      *a_out = program.imm_words[ri.lhs];
      return true;
    }
    if (li.kind == Kind::kImm && ri.kind == Kind::kInput) {
      *x_id = inst.rhs;
      *a_out = program.imm_words[li.lhs];
      return true;
    }
    return false;
  };

  uint32_t x_id = 0;
  int64_t a = 1;
  int64_t c = 0;
  std::optional<uint32_t> mul_id;
  std::optional<uint32_t> add_id;
  const Inst& ri = program.code[root];
  if (match_mul(root, &x_id, &a)) {
    mul_id = root;
  } else if (ri.kind == Kind::kBinary &&
             (ri.op == BinaryOperation::kAdd ||
              ri.op == BinaryOperation::kSubtract)) {
    add_id = root;
    const bool is_sub = ri.op == BinaryOperation::kSubtract;
    uint32_t term_id = 0;
    if (auto rc = Int64ImmValue(program, ri.rhs)) {
      if (is_sub && *rc == std::numeric_limits<int64_t>::min())
        return std::nullopt;
      c = is_sub ? -*rc : *rc;
      term_id = ri.lhs;
    } else if (!is_sub) {
      if (auto lc = Int64ImmValue(program, ri.lhs)) {
        c = *lc;
        term_id = ri.rhs;
      } else {
        return std::nullopt;
      }
    } else {
      return std::nullopt;
    }
    if (program.code[term_id].kind == Kind::kInput &&
        program.code[term_id].type == ValueType::kInt64 &&
        !LambScalar::Predicate(program.code[term_id])) {
      x_id = term_id;
    } else if (match_mul(term_id, &x_id, &a)) {
      mul_id = term_id;
    } else {
      return std::nullopt;
    }
  } else {
    return std::nullopt;
  }

  const StageOptResult analysis = AnalyzeLambScalar(program, {}, guards);
  FactStrength proof = FactStrength::kProven;
  if (mul_id.has_value()) {
    proof = MeetFactStrength(proof, analysis.facts[*mul_id].unchecked);
  }
  if (add_id.has_value()) {
    proof = MeetFactStrength(proof, analysis.facts[*add_id].unchecked);
  }
  if (proof == FactStrength::kNone) return std::nullopt;
  return AffineAggFactor{
      .x_input_slot = program.code[x_id].lhs,
      .scale_a = a,
      .offset_c = c,
      .proof_strength = proof,
  };
}

StatusOr<std::optional<int64_t>> FinalizeAffineSum(
    const AffineAggFactor& factor, platform::Int128 sum_x, uint64_t count_x) {
  if (count_x == 0) return std::optional<int64_t>{std::nullopt};
  platform::Int128 scaled = 0;
  platform::Int128 bias = 0;
  platform::Int128 total = 0;
  if (__builtin_mul_overflow(static_cast<platform::Int128>(factor.scale_a),
                             sum_x, &scaled) ||
      __builtin_mul_overflow(static_cast<platform::Int128>(factor.offset_c),
                             static_cast<platform::Int128>(count_x), &bias) ||
      __builtin_add_overflow(scaled, bias, &total)) {
    return StatusError(StatusCode::kRuntimeError, "SUM overflow");
  }
  if (total <
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::min()) ||
      total >
          static_cast<platform::Int128>(std::numeric_limits<int64_t>::max())) {
    return StatusError(StatusCode::kRuntimeError, "SUM overflow");
  }
  return std::optional<int64_t>{static_cast<int64_t>(total)};
}

std::optional<ConditionalAggMask> TryExtractConditionalAggMask(
    const LambScalar& program, ConditionalAggKind agg_kind) {
  if (!program.Valid() || !program.outputs.empty()) return std::nullopt;
  const uint32_t root = static_cast<uint32_t>(program.code.size() - 1);
  const Inst& inst = program.code[root];
  if (agg_kind == ConditionalAggKind::kCountIf) {
    if (!LambScalar::Predicate(inst)) return std::nullopt;
    return ConditionalAggMask{
        .pred_id = root,
        .value_id = 0,
        .has_value_expr = false,
        .is_count_one = true,
        .zero_on_false = true,
        .empty_is_zero = true,
    };
  }
  // Bare predicates are invalid here: COUNT(p) also counts FALSE, and SUM(p)
  // is not COUNTIF (and returns NULL on empty groups).
  if (LambScalar::Predicate(inst) || inst.kind != Kind::kSelect)
    return std::nullopt;
  const uint32_t pred_id = inst.lhs;
  if (!LambScalar::Predicate(program.code[pred_id])) return std::nullopt;
  const uint32_t then_id = program.SelectThen(root);
  const uint32_t else_id = program.SelectElse(root);
  const Inst& else_inst = program.code[else_id];
  bool else_is_zero = false;
  if (else_inst.kind == Kind::kNull) {
    else_is_zero = false;
  } else if (else_inst.kind == Kind::kImm &&
             else_inst.type == ValueType::kInt64 &&
             !LambScalar::Predicate(else_inst) &&
             program.imm_words[else_inst.lhs] == 0) {
    else_is_zero = true;
  } else {
    return std::nullopt;
  }
  const Inst& then_inst = program.code[then_id];
  const bool is_count_agg = agg_kind == ConditionalAggKind::kCount;
  if (then_inst.kind == Kind::kImm && then_inst.type == ValueType::kInt64 &&
      !LambScalar::Predicate(then_inst) &&
      program.imm_words[then_inst.lhs] == 1) {
    if (is_count_agg) {
      // COUNT(CASE WHEN p THEN 1 ELSE 0 END) counts 0s too.
      if (else_is_zero) return std::nullopt;
      return ConditionalAggMask{
          .pred_id = pred_id,
          .value_id = then_id,
          .has_value_expr = false,
          .is_count_one = true,
          .zero_on_false = true,
          .empty_is_zero = true,
      };
    }
    return ConditionalAggMask{
        .pred_id = pred_id,
        .value_id = then_id,
        .has_value_expr = false,
        .is_count_one = true,
        .zero_on_false = else_is_zero,
        .empty_is_zero = false,
    };
  }
  if (is_count_agg) return std::nullopt;
  if (then_inst.type != ValueType::kInt64 || LambScalar::Predicate(then_inst)) {
    return std::nullopt;
  }
  const StageOptResult analysis = AnalyzeLambScalar(program);
  if (then_id >= analysis.facts.size() ||
      analysis.facts[then_id].error_state != ErrorState::kNever) {
    return std::nullopt;
  }
  return ConditionalAggMask{
      .pred_id = pred_id,
      .value_id = then_id,
      .has_value_expr = true,
      .is_count_one = false,
      .zero_on_false = else_is_zero,
      .empty_is_zero = false,
  };
}

std::optional<int64_t> CombineConditionalAggResult(
    const ConditionalAggMask& mask, uint64_t group_rows, uint64_t matched_rows,
    std::optional<int64_t> agg_val) noexcept {
  if (group_rows == 0) {
    return mask.empty_is_zero ? std::optional<int64_t>{0} : std::nullopt;
  }
  if (matched_rows == 0) {
    return mask.zero_on_false ? std::optional<int64_t>{0} : std::nullopt;
  }
  if (agg_val.has_value()) return agg_val;
  if (mask.zero_on_false && matched_rows < group_rows) {
    return std::optional<int64_t>{0};
  }
  return std::nullopt;
}

uint32_t ComputeCacheAwareTileRows(const TileSizingOptions& options) noexcept {
  static_assert(TileSizingOptions::kMaxNarrowTileRows == kDefaultVectorSize);
  static_assert(TileSizingOptions::kMaxNarrowTileRows ==
                ExactF64Sum::Layout::carry);
  constexpr std::array<uint32_t, 7> kCandidates = {64,   128,  256, 512,
                                                   1024, 2048, 4096};
  const uint32_t max_tile =
      (options.has_k5b_window || !options.allow_wide_tiles)
          ? TileSizingOptions::kMaxNarrowTileRows
          : TileSizingOptions::kMaxWideTileRows;
  const size_t dop = std::max<size_t>(options.dop, 1);
  const size_t bpr = std::max<size_t>(options.bytes_per_row, 1);
  size_t budget = options.l2_per_core_bytes;
  if (options.grant_bytes > 0) {
    budget = std::min(budget, std::max<size_t>(options.grant_bytes / dop, 1));
  }
  const size_t usable =
      budget > options.state_bytes ? (budget - options.state_bytes) / 2 : 0;
  const size_t max_rows = usable / bpr;
  uint32_t chosen = TileSizingOptions::kTileAlignRows;
  for (const uint32_t cand : kCandidates) {
    if (cand > max_tile) break;
    if (static_cast<size_t>(cand) <= max_rows) chosen = cand;
  }
  return chosen;
}

namespace {

struct FrameCost {
  uint32_t gprs{0};
  uint32_t vecs{0};
  uint32_t icache_bytes{0};
  size_t input_cols{0};
  bool heavy{false};
  bool external{false};
  bool may_error{false};
};

[[nodiscard]] FrameCost EstimateFrameCost(const LambScalar* frame,
                                          const StageInputGuards& guards,
                                          ErrorRegime regime,
                                          const StageOptResult* precomputed) {
  FrameCost cost;
  if (frame == nullptr || !frame->Valid()) return cost;
  cost.external = !frame->CanSinkErrors();
  cost.may_error = precomputed != nullptr
                       ? !precomputed->all_unchecked
                       : !ProveOverflowFree(*frame, guards, regime);
  cost.input_cols = frame->num_inputs;
  const size_t n = frame->code.size();
  std::vector<size_t> last_use(n, 0);
  for (size_t i = 0; i < n; ++i) {
    last_use[i] = i;
    frame->ForEachOperand(
        static_cast<uint32_t>(i),
        [&](uint32_t child, LambScalar::Mask) { last_use[child] = i; });
  }
  if (frame->outputs.empty()) {
    last_use[n - 1] = n;
  } else {
    for (const uint32_t r : frame->outputs) last_use[r] = n;
  }
  std::vector<uint32_t> expire_gpr(n + 1, 0);
  std::vector<uint32_t> expire_vec(n + 1, 0);
  for (size_t k = 0; k < n; ++k) {
    if (frame->code[k].kind == Kind::kDerivedFrame) continue;
    if (frame->code[k].type == ValueType::kDouble)
      ++expire_vec[last_use[k]];
    else
      ++expire_gpr[last_use[k]];
  }
  uint32_t live_gpr = 0;
  uint32_t live_vec = 0;
  uint32_t peak_gpr = 0;
  uint32_t peak_vec = 0;
  uint32_t bytes = 0;
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = frame->code[i];
    if (inst.kind == Kind::kDerivedFrame) continue;
    const bool is_vec = inst.type == ValueType::kDouble;
    if (is_vec) {
      peak_vec = std::max(peak_vec, ++live_vec);
    } else {
      peak_gpr = std::max(peak_gpr, ++live_gpr);
    }
    if (inst.kind == Kind::kInput || LambScalar::IsLiteralLeaf(inst.kind)) {
      bytes += 8;
    } else if (inst.kind == Kind::kCallBuiltin) {
      const bool inl = frame->IsInlineBuiltin(i);
      bytes += inl ? 48 : 96;
      if (!inl) cost.heavy = true;
    } else if (inst.kind == Kind::kBinary &&
               (inst.op == BinaryOperation::kDivide ||
                inst.op == BinaryOperation::kModulo ||
                LambScalar::IsLike(inst.op))) {
      bytes += 64;
      cost.heavy = true;
    } else if (inst.kind == Kind::kInSet || inst.type == ValueType::kNumeric ||
               LambScalar::SliceInput(inst.type)) {
      bytes += 64;
      cost.heavy = true;
    } else {
      bytes += 16;
    }
    live_vec -= expire_vec[i];
    live_gpr -= expire_gpr[i];
  }
  if (n >= 12) cost.heavy = true;
  cost.gprs = peak_gpr;
  cost.vecs = peak_vec;
  cost.icache_bytes = bytes;
  return cost;
}

}  // namespace

void PlanStageRegions(StageProgram& stage,
                      std::span<const LambScalar* const> frames,
                      const StagePlanOptions& options) {
  if (stage.rof_planned || !stage.Valid()) return;
  const size_t n = stage.ops.size();

  auto hint_at = [&](size_t idx) -> StageOpPlanHint {
    return idx < options.op_hints.size() ? options.op_hints[idx]
                                         : StageOpPlanHint{};
  };
  auto frame_at = [&](const StageProgram::Op& op) -> const LambScalar* {
    if (op.kind != StageProgram::OpKind::kFilter &&
        op.kind != StageProgram::OpKind::kProject)
      return nullptr;
    return op.scalar_id < frames.size() ? frames[op.scalar_id] : nullptr;
  };

  std::vector<FrameCost> costs(n);
  for (size_t i = 0; i < n; ++i) {
    const StageProgram::Op& op = stage.ops[i];
    if (StageProgram::FamilyOf(op.kind) == StageProgram::OpFamily::kCall) {
      costs[i].external = true;
      costs[i].may_error = true;
      costs[i].heavy = true;
      costs[i].icache_bytes += 96;
    } else if (op.kind == StageProgram::OpKind::kRfInsert ||
               op.kind == StageProgram::OpKind::kHtInsertBuild ||
               op.kind == StageProgram::OpKind::kHtUpsertHit ||
               op.kind == StageProgram::OpKind::kAggUpdate ||
               op.kind == StageProgram::OpKind::kTopnOffer ||
               op.kind == StageProgram::OpKind::kSwcScatter) {
      costs[i].external = true;
      costs[i].icache_bytes += 64;
    } else {
      const LambScalar* frame = frame_at(op);
      const StageOptResult* precomputed =
          (frame != nullptr && op.scalar_id < options.frame_analyses.size())
              ? &options.frame_analyses[op.scalar_id]
              : nullptr;
      costs[i] =
          EstimateFrameCost(frame, options.guards, op.regime, precomputed);
    }
    const StageOpPlanHint h = hint_at(i);
    costs[i].gprs += h.extra_live_gprs;
    costs[i].vecs += h.extra_live_vecs;
    costs[i].icache_bytes += h.extra_icache_bytes;
    costs[i].heavy = costs[i].heavy || h.heavy_compute;
    costs[i].external = costs[i].external || h.has_irreversible_state;
  }

  const bool can_sink_stage = stage.CanSinkErrors();
  std::vector<StageProgram::KernelRegion> regions;
  uint32_t reg_begin = 0;
  StageProgram::CutReason reg_entry = StageProgram::CutReason::kNone;
  bool reg_has_compute = false;
  bool reg_may_error = false;
  bool reg_uses_k5b = false;
  bool reg_seen_filter_or_project = false;
  bool reg_in_external_project = false;
  bool prev_was_filter = false;
  size_t reg_state_bytes = 0;
  size_t prev_filter_cols = 0;
  uint32_t reg_gprs = 0;
  uint32_t reg_vecs = 0;
  uint32_t reg_icache = 0;

  auto flush_region = [&](uint32_t end) {
    TileSizingOptions t_opts;
    t_opts.bytes_per_row = options.bytes_per_row;
    t_opts.state_bytes = reg_state_bytes;
    t_opts.l2_per_core_bytes = options.l2_per_core_bytes;
    t_opts.dop = options.dop;
    t_opts.grant_bytes = options.grant_bytes;
    t_opts.has_k5b_window = reg_uses_k5b;
    t_opts.allow_wide_tiles = options.allow_wide_tiles;
    regions.push_back(StageProgram::KernelRegion{
        .op_begin = reg_begin,
        .op_end = end,
        .domain_in = stage.ops[reg_begin].domain_in,
        .domain_out = stage.ops[end - 1].domain_out,
        .tile_rows = ComputeCacheAwareTileRows(t_opts),
        .entry_cut = reg_entry,
        .uses_k5b_window = reg_uses_k5b,
    });
  };

  for (size_t i = 0; i < n; ++i) {
    const StageProgram::Op& op = stage.ops[i];
    const StageOpPlanHint h = hint_at(i);
    const FrameCost& c = costs[i];
    const StageProgram::OpFamily fam = StageProgram::FamilyOf(op.kind);
    const bool is_compute = fam != StageProgram::OpFamily::kScanCol &&
                            fam != StageProgram::OpFamily::kConst &&
                            fam != StageProgram::OpFamily::kBarrier;

    // Never emit scan-only leading regions or split off the trailing barrier.
    if (reg_has_compute && is_compute) {
      using enum StageProgram::CutReason;
      StageProgram::CutReason cut = kNone;
      const DomainKind out_kind = stage.domains[op.domain_out].kind;
      // Cut 1: SIMD sequential -> random-access state exceeding L2 per core.
      if (h.random_state_bytes > options.l2_per_core_bytes) {
        cut = kRandomAccess;
      }
      // Cut 2: sharp selectivity drop (0.02 <= sigma < 0.25) with heavy or
      // wide downstream work. Ultra-low sigma (< 0.02) stays fused for L10
      // Word64 skip.
      if (cut == kNone && prev_was_filter &&
          options.filter_selectivity.has_value()) {
        const double sigma = options.filter_selectivity->value;
        if (std::isfinite(sigma) &&
            sigma >= StagePlanOptions::kSelectivityCutLow &&
            sigma < StagePlanOptions::kSelectivityCutHigh) {
          bool downstream_heavy = c.heavy;
          size_t extra_cols = h.extra_input_cols;
          if (stage.input_cols.size() > prev_filter_cols) {
            extra_cols = std::max(extra_cols,
                                  stage.input_cols.size() - prev_filter_cols);
          }
          for (size_t j = i; j < n; ++j) {
            if (stage.ops[j].kind != StageProgram::OpKind::kProject) continue;
            downstream_heavy = downstream_heavy || costs[j].heavy;
            if (costs[j].input_cols > prev_filter_cols) {
              extra_cols =
                  std::max(extra_cols, costs[j].input_cols - prev_filter_cols);
            }
          }
          if (downstream_heavy || extra_cols >= 2) cut = kSelectivityDrop;
        }
      }
      // Cut 3: 1:N expansion / non-scalar domain transition.
      if (cut == kNone && (h.expands_rows || !CanFuseScalarDomain(out_kind))) {
        cut = kExpand;
      }
      // Cut 4: external/arena call or irreversible sink after a may-error op,
      // or a non-sinkable barrier crossing into a projection. Keep each frame's
      // kCallTile ops grouped with their owning op: `[kCallTile..., kFilter]`
      // before any filter/project, and `[kProject, kCallTile...]` after an
      // external projection.
      const bool same_filter_call_tile =
          !reg_seen_filter_or_project &&
          (op.kind == StageProgram::OpKind::kCallTile ||
           op.kind == StageProgram::OpKind::kFilter);
      const bool same_project_call_tile =
          op.kind == StageProgram::OpKind::kCallTile && reg_in_external_project;
      const bool same_frame_call_tile =
          same_filter_call_tile || same_project_call_tile;
      if (cut == kNone && reg_may_error && !same_frame_call_tile &&
          (c.external ||
           (!can_sink_stage && op.kind == StageProgram::OpKind::kProject))) {
        cut = kExternalOrBarrier;
      }
      // Cut 5: register or instruction-cache pressure.
      if (cut == kNone &&
          (reg_gprs + c.gprs > options.max_live_gprs ||
           reg_vecs + c.vecs > options.max_live_vecs ||
           reg_icache + c.icache_bytes > options.max_icache_bytes)) {
        cut = kRegisterOrIcachePressure;
      }
      // Cut 6: Wave D L11 hit/miss split hook.
      if (cut == kNone && h.splits_hit_miss) {
        cut = kHitMiss;
      }

      if (cut != kNone) {
        flush_region(static_cast<uint32_t>(i));
        reg_begin = static_cast<uint32_t>(i);
        reg_entry = cut;
        reg_has_compute = false;
        reg_may_error = false;
        reg_uses_k5b = false;
        reg_seen_filter_or_project = false;
        reg_in_external_project = false;
        prev_was_filter = false;
        reg_state_bytes = 0;
        prev_filter_cols = 0;
        reg_gprs = 0;
        reg_vecs = 0;
        reg_icache = 0;
      }
    }

    if (is_compute) {
      reg_has_compute = true;
      reg_may_error = reg_may_error || c.may_error;
      reg_uses_k5b = reg_uses_k5b || h.uses_k5b_window;
      reg_state_bytes += h.random_state_bytes;
      reg_gprs += c.gprs;
      reg_vecs += c.vecs;
      reg_icache += c.icache_bytes;
      prev_was_filter = op.kind == StageProgram::OpKind::kFilter;
      if (prev_was_filter) prev_filter_cols = c.input_cols;
      if (op.kind == StageProgram::OpKind::kFilter) {
        reg_seen_filter_or_project = true;
        reg_in_external_project = false;
      } else if (op.kind == StageProgram::OpKind::kProject) {
        reg_seen_filter_or_project = true;
        reg_in_external_project = c.external;
      }
    }
  }
  flush_region(static_cast<uint32_t>(n));
  stage.regions = std::move(regions);
  stage.rof_planned = true;
}

bool CanFuseStageEdge(const FusionNodeDesc& producer,
                      const FusionNodeDesc& consumer) noexcept {
  return producer.scalar_eligible && consumer.scalar_eligible &&
         CanFuseScalarDomain(producer.domain_kind) &&
         CanFuseScalarDomain(consumer.domain_kind) && !producer.shared_cte &&
         !consumer.shared_cte && !producer.has_regions &&
         !consumer.has_regions && producer.user_count == 1 &&
         consumer.covers_input;
}

std::vector<FusionSpan> PlanMaximalFusion(
    std::span<const FusionNodeDesc> nodes) {
  const size_t n = nodes.size();
  std::vector<uint32_t> span_begin(n, FusionNodeDesc::kNoProducer);
  std::vector<uint32_t> span_len(n, 0);
  std::vector<uint8_t> extended(n, 0);

  for (size_t i = 0; i < n; ++i) {
    if (!nodes[i].scalar_eligible || !CanFuseScalarDomain(nodes[i].domain_kind))
      continue;
    const uint32_t p = nodes[i].producer;
    if (p < i && CanFuseStageEdge(nodes[p], nodes[i])) {
      span_begin[i] =
          span_begin[p] != FusionNodeDesc::kNoProducer ? span_begin[p] : p;
      span_len[i] = span_len[p] + 1U;
      extended[p] = 1;
    } else {
      span_begin[i] = static_cast<uint32_t>(i);
      span_len[i] = 1;
    }
  }

  std::vector<FusionSpan> spans;
  for (size_t i = 0; i < n; ++i) {
    if (extended[i] == 0 && span_len[i] >= 2) {
      spans.push_back(
          FusionSpan{span_begin[i], static_cast<uint32_t>(i), span_len[i]});
    }
  }
  return spans;
}

namespace {

// O(N) forward topological tables for S1/S2 so shared diamond DAGs never
// trigger exponential recursion.
[[nodiscard]] std::vector<uint8_t> ComputePureCommutableTable(
    const LambScalar& program, std::span<const InstMeta> meta,
    uint32_t root_mask) {
  const size_t n = program.code.size();
  std::vector<uint8_t> pure(n, 0);
  for (size_t i = 0; i < n; ++i) {
    if (program.MaskOf(i) != root_mask || meta[i].MayError() ||
        meta[i].HasFatal()) {
      continue;
    }
    uint8_t ok = 1;
    program.ForEachOperand(static_cast<uint32_t>(i),
                           [&](uint32_t child, LambScalar::Mask) {
                             ok = static_cast<uint8_t>(ok & pure[child]);
                           });
    pure[i] = ok;
  }
  return pure;
}

[[nodiscard]] std::vector<double> ComputeConjunctCostTable(
    const LambScalar& program) {
  constexpr double kMaxCost = 1e12;
  const size_t n = program.code.size();
  std::vector<double> costs(n, 0.0);
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    if (inst.kind == Kind::kInput) {
      costs[i] =
          LambScalar::SliceInput(inst.type) || inst.type == ValueType::kNumeric
              ? 8.0
              : 1.0;
      continue;
    }
    double cost = 1.0;
    if (inst.kind == Kind::kCallBuiltin) {
      cost = program.IsInlineBuiltin(i) ? 3.0 : 25.0;
    } else if (inst.kind == Kind::kInSet || inst.type == ValueType::kNumeric ||
               (inst.kind == Kind::kBinary &&
                LambScalar::SliceInput(program.code[inst.lhs].type))) {
      cost = 16.0;
    }
    program.ForEachOperand(static_cast<uint32_t>(i),
                           [&](uint32_t child, LambScalar::Mask) {
                             cost = std::min(kMaxCost, cost + costs[child]);
                           });
    costs[i] = cost;
  }
  return costs;
}

void CollectAndConjuncts(const LambScalar& program,
                         std::span<const uint8_t> pure, uint32_t root_id,
                         uint32_t root_mask, std::vector<uint32_t>& out) {
  std::vector<uint8_t> visited(program.code.size(), 0);
  std::vector<uint32_t> stack;
  stack.push_back(root_id);
  while (!stack.empty()) {
    const uint32_t id = stack.back();
    stack.pop_back();
    if (visited[id] != 0) continue;
    visited[id] = 1;
    const Inst& inst = program.code[id];
    if (inst.kind == Kind::kBinary && inst.op == BinaryOperation::kAnd &&
        program.MaskOf(id) == root_mask && pure[id] != 0) {
      // Push RHS first so LHS is emitted first (preserves original order).
      stack.push_back(inst.rhs);
      stack.push_back(inst.lhs);
      continue;
    }
    out.push_back(id);
  }
}

[[nodiscard]] std::vector<uint8_t> ComputeCheapFixedPredicateTable(
    const LambScalar& program, const StageOptResult& analysis) {
  const size_t n = program.code.size();
  std::vector<uint8_t> cheap(n, 0);
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    if (i >= analysis.facts.size() ||
        analysis.facts[i].error_state != ErrorState::kNever)
      continue;
    if (inst.kind == Kind::kCallBuiltin || inst.kind == Kind::kInSet ||
        inst.type == ValueType::kNumeric)
      continue;
    if (inst.kind == Kind::kBinary &&
        (LambScalar::SliceInput(program.code[inst.lhs].type) ||
         LambScalar::SliceInput(program.code[inst.rhs].type) ||
         program.code[inst.lhs].type == ValueType::kNumeric ||
         program.code[inst.rhs].type == ValueType::kNumeric))
      continue;
    uint8_t ok = 1;
    program.ForEachOperand(static_cast<uint32_t>(i),
                           [&](uint32_t child, LambScalar::Mask) {
                             ok = static_cast<uint8_t>(ok & cheap[child]);
                           });
    cheap[i] = ok;
  }
  return cheap;
}

}  // namespace

std::vector<uint32_t> PlanConjunctOrder(
    const LambScalar& program, uint32_t root_and_id,
    std::span<const Estimate<double>> stop_probs) {
  if (!program.Valid() || root_and_id >= program.code.size()) return {};
  const auto meta = program.Analyze();
  const uint32_t root_mask = program.MaskOf(root_and_id);
  const auto pure = ComputePureCommutableTable(program, meta, root_mask);
  std::vector<uint32_t> leaves;
  CollectAndConjuncts(program, pure, root_and_id, root_mask, leaves);
  if (leaves.size() <= 1) return leaves;
  // Reorder only when every conjunct is pure and G4-commutable.
  for (const uint32_t id : leaves) {
    if (pure[id] == 0) return leaves;
  }
  const auto costs = ComputeConjunctCostTable(program);
  struct Scored {
    uint32_t id{};
    double key{};
    size_t orig{};
  };
  std::vector<Scored> scored;
  scored.reserve(leaves.size());
  for (size_t i = 0; i < leaves.size(); ++i) {
    const double cost = costs[leaves[i]];
    const double p =
        (i < stop_probs.size() && std::isfinite(stop_probs[i].value))
            ? std::clamp(stop_probs[i].value, 0.0, 1.0)
            : 0.5;
    // P(stop) == 0 is forced to the tail (infinite cost-per-stop ratio).
    const double key =
        p <= 0.0 ? std::numeric_limits<double>::infinity() : (cost / p);
    scored.push_back(Scored{leaves[i], key, i});
  }
  std::stable_sort(scored.begin(), scored.end(),
                   [](const Scored& a, const Scored& b) {
                     if (a.key != b.key) return a.key < b.key;
                     return a.orig < b.orig;
                   });
  std::vector<uint32_t> ordered;
  ordered.reserve(scored.size());
  for (const Scored& s : scored) ordered.push_back(s.id);
  return ordered;
}

PredicateClusterPlan PlanPredicateClusters(const LambScalar& program,
                                           const StageOptResult& analysis) {
  PredicateClusterPlan plan;
  if (!program.Valid() || !program.outputs.empty()) return plan;
  const auto meta = program.Analyze();
  const auto root = static_cast<uint32_t>(program.code.size() - 1);
  const uint32_t root_mask = program.MaskOf(root);
  const auto pure = ComputePureCommutableTable(program, meta, root_mask);
  const auto cheap = ComputeCheapFixedPredicateTable(program, analysis);
  std::vector<uint32_t> leaves;
  CollectAndConjuncts(program, pure, root, root_mask, leaves);
  for (const uint32_t id : leaves) {
    if (cheap[id] != 0) {
      plan.cheap_simd_ids.push_back(id);
    } else {
      plan.gated_heavy_ids.push_back(id);
    }
  }
  plan.emit_empty_mask_check =
      !plan.cheap_simd_ids.empty() && !plan.gated_heavy_ids.empty();
  return plan;
}

MaskRepr ChooseMaskRepr(uint32_t tile_rows, double selectivity,
                        bool contiguous_run, bool weighted) noexcept {
  if (selectivity <= 0.0) return MaskRepr::kEmpty;
  if (selectivity >= 1.0) return MaskRepr::kAll;
  if (weighted) return MaskRepr::kRunWeighted;
  if (contiguous_run) return MaskRepr::kRange;
  if (selectivity < 0.05) {
    return tile_rows <= 65536U ? MaskRepr::kRowListU16 : MaskRepr::kRowListU32;
  }
  return MaskRepr::kBitmask;
}

BranchStrategy ChooseBranchStrategy(bool has_volatile_or_corr,
                                    bool pure_and_light,
                                    double active_density) noexcept {
  if (has_volatile_or_corr) return BranchStrategy::kActiveMaskSplit;
  if (active_density < 0.05) return BranchStrategy::kSparseRowList;
  if (pure_and_light) return BranchStrategy::kTrapFreeSelect;
  return BranchStrategy::kMaskedBranch;
}

LoadStrategy ChooseLoadStrategy(bool is_flat_initialized_inbounds,
                                uint32_t elem_bytes,
                                double active_density) noexcept {
  if (!is_flat_initialized_inbounds) return LoadStrategy::kScalarIndexed;
  const double elems_per_line = static_cast<double>(
      std::max<uint32_t>(1U, 64U / std::max(1U, elem_bytes)));
  return (active_density * elems_per_line >= 1.5)
             ? LoadStrategy::kContiguousBulk
             : LoadStrategy::kGather;
}

// --- Wave E.1-codec: C1-C7 two-stage codec boundary, GCM hoist/sink, L14 ---

CodecDesc BindPaxCodecDesc(PaxChunk::Scheme scheme, ValueType type,
                           BlockVisibility visibility, bool is_unsigned,
                           bool has_null, uint8_t width_bits, uint8_t collation,
                           uint64_t dict_id, uint64_t dict_gen,
                           uint32_t dict_size, int64_t for_base,
                           int64_t for_step) noexcept {
  static_assert(kPaxSchemeCount == 11);
  CodecDesc d;
  d.source_kind = CodecSourceKind::kPax;
  d.pax_scheme = scheme;
  d.value_type = type;
  d.visibility = visibility;
  d.is_unsigned = is_unsigned;
  d.has_null = has_null;
  d.width_bits = width_bits;
  d.collation = collation;
  d.dict_id = dict_id;
  d.dict_gen = dict_gen;
  d.dict_size = dict_size;
  d.for_base = for_base;
  d.for_step = for_step;
  switch (scheme) {
    case PaxChunk::Scheme::kConst:
      d.canonical_repr = CanonicalRepr::kConst;
      break;
    case PaxChunk::Scheme::kRle:
      d.canonical_repr = CanonicalRepr::kRle;
      break;
    case PaxChunk::Scheme::kForBp:
      d.canonical_repr = CanonicalRepr::kForBitPack;
      break;
    case PaxChunk::Scheme::kDict:
    case PaxChunk::Scheme::kOpDict:
      d.canonical_repr = CanonicalRepr::kDictCodes;
      d.dict_kind = TlcsDictKind::kCompleteNarrow;
      break;
    case PaxChunk::Scheme::kPlain:
    case PaxChunk::Scheme::kDeltaFp:
    case PaxChunk::Scheme::kBitWeave:
    case PaxChunk::Scheme::kFsst:
    case PaxChunk::Scheme::kAlp:
    case PaxChunk::Scheme::kChimp128:
      d.canonical_repr = CanonicalRepr::kFlat;
      break;
  }
  return d;
}

CodecDesc BindTlcsCodecDesc(TlcsColumnEncoding encoding, TlcsDictKind dict_kind,
                            ValueType type, BlockVisibility visibility,
                            bool is_unsigned, bool has_null, uint8_t width_bits,
                            uint8_t collation, uint64_t dict_id,
                            uint64_t dict_gen, uint32_t dict_size,
                            int64_t for_base, int64_t for_step) noexcept {
  CodecDesc d;
  d.source_kind = CodecSourceKind::kTlcs;
  d.tlcs_encoding = encoding;
  d.dict_kind = dict_kind;
  d.value_type = type;
  d.visibility = visibility;
  d.is_unsigned = is_unsigned;
  d.has_null = has_null;
  d.width_bits = width_bits;
  d.collation = collation;
  d.dict_id = dict_id;
  d.dict_gen = dict_gen;
  d.dict_size = dict_size;
  d.for_base = for_base;
  d.for_step = for_step;
  switch (encoding) {
    case TlcsColumnEncoding::kConstNull:
      d.canonical_repr = CanonicalRepr::kConst;
      break;
    case TlcsColumnEncoding::kNarrowDict:
    case TlcsColumnEncoding::kVarCharFrontDict:
      // kPartialFrozen carries non-dictionary exception rows: keep canonical
      // repr as kFlat so Stage 2 never drops exception rows silently.
      d.canonical_repr = dict_kind == TlcsDictKind::kCompleteNarrow
                             ? CanonicalRepr::kDictCodes
                             : CanonicalRepr::kFlat;
      break;
    case TlcsColumnEncoding::kFor:
    case TlcsColumnEncoding::kBitPackedFor:
      d.canonical_repr = CanonicalRepr::kForBitPack;
      break;
    case TlcsColumnEncoding::kRawDouble:
    case TlcsColumnEncoding::kVarChar:
    case TlcsColumnEncoding::kTemporalText:
    case TlcsColumnEncoding::kXorDouble:
    case TlcsColumnEncoding::kVarCharPhraseTable:
    case TlcsColumnEncoding::kZstdVarChar:
    case TlcsColumnEncoding::kZstdNumeric:
    case TlcsColumnEncoding::kPaxNativeNumeric:
    case TlcsColumnEncoding::kPaxNativeVarChar:
      d.canonical_repr = CanonicalRepr::kFlat;
      break;
  }
  return d;
}

bool CodecBoundaryValid(const CodecDesc& desc) noexcept {
  if (desc.value_type == ValueType::kNull &&
      desc.canonical_repr != CanonicalRepr::kConst) {
    return false;
  }
  if (desc.width_bits == 0 || desc.width_bits > 64) return false;
  if (desc.collation > 2) return false;
  if (desc.source_kind == CodecSourceKind::kPax) {
    if (static_cast<size_t>(desc.pax_scheme) >= kPaxSchemeCount) return false;
  } else {
    if (static_cast<uint8_t>(desc.tlcs_encoding) >
        static_cast<uint8_t>(TlcsColumnEncoding::kPaxNativeVarChar)) {
      return false;
    }
  }
  if (desc.canonical_repr == CanonicalRepr::kDictCodes &&
      (desc.dict_size == 0 ||
       desc.dict_kind != TlcsDictKind::kCompleteNarrow)) {
    return false;
  }
  if (desc.canonical_repr == CanonicalRepr::kForBitPack && desc.for_step <= 0) {
    return false;
  }
  return true;
}

ScopeHoistPlan PlanScopeHoist(const LambScalar& program,
                              std::span<const CodecDesc> input_codecs) {
  ScopeHoistPlan plan;
  if (!program.Valid()) return plan;
  const size_t n = program.code.size();
  const auto meta = program.Analyze();
  plan.scopes.assign(n, FreqScope::Row());
  plan.observe_err_on_active_only.assign(n, 0);

  auto input_scope = [&](uint32_t slot) -> FreqScope {
    if (slot >= input_codecs.size()) return FreqScope::Row();
    const CodecDesc& cd = input_codecs[slot];
    switch (cd.canonical_repr) {
      case CanonicalRepr::kConst:
        return FreqScope::Uniform(TemporalRank::kSubRegion);
      case CanonicalRepr::kRle:
        return FreqScope::Run(slot, /*run_id=*/0, TemporalRank::kSubRegion);
      case CanonicalRepr::kDictCodes:
        return (cd.dict_id != 0 && cd.dict_gen != 0)
                   ? FreqScope::Dict(slot, cd.dict_id, cd.dict_gen,
                                     TemporalRank::kSubRegion)
                   : FreqScope::Row();
      case CanonicalRepr::kForBitPack:
      case CanonicalRepr::kFlat:
      case CanonicalRepr::kRowRef:
        return FreqScope::Row();
    }
    return FreqScope::Row();
  };

  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    FreqScope sc = FreqScope::Uniform(TemporalRank::kStatic);
    switch (inst.kind) {
      case Kind::kImm:
      case Kind::kNull:
        sc = FreqScope::Uniform(TemporalRank::kStatic);
        break;
      case Kind::kFrameSlot:
      case Kind::kDerivedFrame:
        sc = FreqScope::Uniform(TemporalRank::kQuery);
        break;
      case Kind::kInput:
        sc = input_scope(inst.lhs);
        break;
      case Kind::kMask:
        sc = plan.scopes[inst.lhs];
        break;
      case Kind::kInSet:
        sc = FreqScope::Join(FreqScope::Uniform(TemporalRank::kQuery),
                             plan.scopes[inst.lhs]);
        break;
      default:
        program.ForEachOperand(static_cast<uint32_t>(i),
                               [&](uint32_t child, LambScalar::Mask) {
                                 sc = FreqScope::Join(sc, plan.scopes[child]);
                               });
        break;
    }
    if (const uint32_t m = program.MaskOf(i); m != LambScalar::kRootMask) {
      sc = FreqScope::Join(sc, plan.scopes[m - 1]);
    }
    if (meta[i].HasFatal()) {
      // Fatal/arena operations must never be hoisted above row execution or
      // speculated onto inactive/empty lanes.
      sc = FreqScope::Row();
    } else if (meta[i].MayError() && !sc.IsRowVarying()) {
      // C2: hoisted fallible ops precompute (val, err) and observe err only on
      // active lanes so empty inputs never introduce spurious errors.
      plan.observe_err_on_active_only[i] = 1;
    }
    plan.scopes[i] = sc;
  }
  return plan;
}

CodecPredPlan CanPushCodecPredicate(const CodecDesc& desc,
                                    uint8_t required_collation,
                                    bool is_empty_check,
                                    bool has_exception_patch_path) noexcept {
  CodecPredPlan out;
  if (!CodecBoundaryValid(desc)) return out;
  if (desc.source_kind == CodecSourceKind::kPax &&
      desc.pax_scheme == PaxChunk::Scheme::kFsst) {
    // Non-canonical FSST coding: strictly empty-only (compressed length == 0).
    out.can_push = is_empty_check;
    out.empty_only = true;
    return out;
  }
  if (desc.source_kind == CodecSourceKind::kPax &&
      desc.pax_scheme == PaxChunk::Scheme::kAlp) {
    out.can_push = has_exception_patch_path;
    out.requires_exception_patches = true;
    return out;
  }
  switch (desc.canonical_repr) {
    case CanonicalRepr::kConst:
      out.can_push = true;
      return out;
    case CanonicalRepr::kRle:
      out.can_push = true;
      out.run_level = true;
      return out;
    case CanonicalRepr::kForBitPack:
      out.can_push = desc.value_type == ValueType::kInt64 ||
                     desc.value_type == ValueType::kDate ||
                     desc.value_type == ValueType::kTime;
      return out;
    case CanonicalRepr::kDictCodes:
      out.can_push = desc.dict_kind == TlcsDictKind::kCompleteNarrow &&
                     (desc.value_type != ValueType::kVarChar ||
                      desc.collation == required_collation);
      return out;
    case CanonicalRepr::kFlat:
    case CanonicalRepr::kRowRef:
      return out;
  }
  return out;
}

DictFunctorPlan PlanDictFunctorLut(const CodecDesc& desc, bool injective,
                                   Monotonicity monotonicity,
                                   bool has_exception_handler) noexcept {
  DictFunctorPlan out;
  if (!CodecBoundaryValid(desc)) return out;
  const bool is_dict =
      desc.canonical_repr == CanonicalRepr::kDictCodes ||
      (desc.source_kind == CodecSourceKind::kTlcs &&
       (desc.tlcs_encoding == TlcsColumnEncoding::kNarrowDict ||
        desc.tlcs_encoding == TlcsColumnEncoding::kVarCharFrontDict));
  if (!is_dict || desc.dict_size == 0 || desc.dict_size > 64) return out;
  if (desc.dict_kind == TlcsDictKind::kPartialFrozen &&
      !has_exception_handler) {
    return out;
  }
  out.eligible = true;
  out.simd_shuffle_16 = (desc.dict_size <= 16);
  out.u64_bitset_pred = (desc.dict_size <= 64);
  out.invalidates_uniqueness = !injective;
  out.invalidates_order = (monotonicity != Monotonicity::kAsc);
  out.monotonicity = monotonicity;
  out.observe_err_on_referenced_only = true;
  return out;
}

CodecAggPlan CanPushCodecAggregate(const CodecDesc& desc, CodecAggKind kind,
                                   bool pred_holds_all, size_t state_bytes,
                                   size_t l2_budget_bytes,
                                   size_t grant_bytes) noexcept {
  CodecAggPlan out;
  if (!CodecBoundaryValid(desc) ||
      desc.visibility != BlockVisibility::kAllVisible || !pred_holds_all) {
    return out;
  }
  const bool is_double_or_alp =
      desc.value_type == ValueType::kDouble ||
      (desc.source_kind == CodecSourceKind::kPax &&
       desc.pax_scheme == PaxChunk::Scheme::kAlp) ||
      (desc.source_kind == CodecSourceKind::kTlcs &&
       (desc.tlcs_encoding == TlcsColumnEncoding::kXorDouble ||
        desc.tlcs_encoding == TlcsColumnEncoding::kRawDouble));
  const bool is_signed_int64 =
      !desc.is_unsigned && desc.value_type == ValueType::kInt64;
  if (kind == CodecAggKind::kSum) {
    // C5: SUM summary pushdown is restricted to signed INT64; never substitute
    // integer sum for ALP/DOUBLE (ExactF64Sum required) or unsupported types.
    if (!is_signed_int64 || is_double_or_alp) return out;
  } else if (kind == CodecAggKind::kMinMax) {
    const bool min_max_type_ok =
        desc.value_type == ValueType::kInt64 ||
        desc.value_type == ValueType::kDate ||
        desc.value_type == ValueType::kTime ||
        desc.value_type == ValueType::kDouble ||
        desc.value_type == ValueType::kBytes ||
        (desc.value_type == ValueType::kVarChar && desc.collation != 2);
    if (!min_max_type_ok) return out;
  }
  out.can_push_summary = true;
  out.allow_int_sum = (kind == CodecAggKind::kSum && is_signed_int64);
  out.weighted_const_or_rle = (desc.canonical_repr == CanonicalRepr::kConst ||
                               desc.canonical_repr == CanonicalRepr::kRle);
  if (desc.canonical_repr == CanonicalRepr::kDictCodes && state_bytes > 0 &&
      grant_bytes > 0) {
    const bool fits_l2 = desc.dict_size <= l2_budget_bytes / state_bytes;
    const bool fits_grant = desc.dict_size <= grant_bytes / state_bytes;
    out.dict_two_stage_local = fits_l2 && fits_grant;
  }
  return out;
}

SinkPinPlan PlanSinkGcmLateAndPin(const LambScalar& program,
                                  std::span<const CodecDesc> input_codecs,
                                  bool consecutive_gathers) {
  SinkPinPlan plan;
  if (!program.Valid()) return plan;
  for (size_t i = 0; i < input_codecs.size(); ++i) {
    const CodecDesc& cd = input_codecs[i];
    if (cd.source_kind == CodecSourceKind::kTlcs &&
        (LambScalar::SliceInput(cd.value_type) ||
         cd.canonical_repr == CanonicalRepr::kDictCodes)) {
      plan.requires_buffer_pin = true;
      plan.owns_copy_before_spill = true;
    }
  }
  plan.coalesce_gather = consecutive_gathers;
  if (program.outputs.empty()) {
    plan.late_mask_id =
        program.MaskOf(static_cast<uint32_t>(program.code.size() - 1));
    return plan;
  }
  const auto meta = program.Analyze();
  uint32_t common = program.MaskOf(program.outputs[0]);
  for (size_t i = 1; i < program.outputs.size(); ++i) {
    const uint32_t m = program.MaskOf(program.outputs[i]);
    if (common == m) continue;
    if (SafeMaskDominates(program, meta, m, common)) {
      common = m;
    } else if (!SafeMaskDominates(program, meta, common, m)) {
      common = LambScalar::kRootMask;
      break;
    }
  }
  plan.late_mask_id = common;
  return plan;
}

DictJoinPlan PlanDictCodeJoin(const CodecDesc& lhs, const CodecDesc& rhs,
                              uint64_t est_rows) noexcept {
  DictJoinPlan out;
  if (!CodecBoundaryValid(lhs) || !CodecBoundaryValid(rhs)) return out;
  if (lhs.canonical_repr != CanonicalRepr::kDictCodes ||
      rhs.canonical_repr != CanonicalRepr::kDictCodes) {
    return out;
  }
  if (lhs.value_type != rhs.value_type || lhs.is_unsigned != rhs.is_unsigned ||
      lhs.value_type == ValueType::kDouble) {
    return out;
  }
  out.many_to_one = (lhs.collation == 2 || rhs.collation == 2);
  out.check_partial_frozen_exceptions =
      lhs.dict_kind == TlcsDictKind::kPartialFrozen ||
      rhs.dict_kind == TlcsDictKind::kPartialFrozen;
  if (lhs.dict_id != 0 && lhs.dict_gen != 0 && lhs.dict_id == rhs.dict_id &&
      lhs.dict_gen == rhs.dict_gen && lhs.collation == rhs.collation &&
      !out.check_partial_frozen_exceptions && !out.many_to_one) {
    out.strategy = DictJoinStrategy::kDirectCodeCompare;
    return out;
  }
  const uint32_t small_dict = std::min(lhs.dict_size, rhs.dict_size);
  if (small_dict > 0 && small_dict <= 4096 &&
      static_cast<uint64_t>(small_dict) * 8ULL < est_rows) {
    out.strategy = DictJoinStrategy::kBuildCodeRemap;
  }
  return out;
}

bool ShouldRematAcrossCut(bool can_duplicate, bool error_free,
                          bool proven_ok_upstream, double eval_cost,
                          double scratch_write_cost, double scratch_read_cost,
                          double l1_pressure_cost) noexcept {
  if (!can_duplicate || (!error_free && !proven_ok_upstream)) return false;
  if (!std::isfinite(eval_cost) || !std::isfinite(scratch_write_cost) ||
      !std::isfinite(scratch_read_cost) || !std::isfinite(l1_pressure_cost)) {
    return false;
  }
  return eval_cost < scratch_write_cost + scratch_read_cost + l1_pressure_cost;
}

CodecStagePlan PlanCodecStage(const LambScalar& program,
                              std::span<const CodecDesc> input_codecs,
                              bool consecutive_gathers) {
  CodecStagePlan out;
  out.boundary_ok = program.Valid();
  out.pred_plans.reserve(input_codecs.size());
  out.dict_functors.reserve(input_codecs.size());
  const bool single_identity = out.boundary_ok && program.outputs.empty() &&
                               program.code.size() == 1 &&
                               program.code[0].kind == Kind::kInput;
  for (size_t idx = 0; idx < input_codecs.size(); ++idx) {
    const CodecDesc& cd = input_codecs[idx];
    out.boundary_ok = out.boundary_ok && CodecBoundaryValid(cd);
    out.pred_plans.push_back(CanPushCodecPredicate(cd, cd.collation));
    const bool is_id = single_identity && program.code[0].lhs == idx;
    out.dict_functors.push_back(
        PlanDictFunctorLut(cd, /*injective=*/is_id,
                           is_id ? Monotonicity::kAsc : Monotonicity::kNone));
  }
  if (!out.boundary_ok) return out;
  out.hoist = PlanScopeHoist(program, input_codecs);
  out.pin_plan =
      PlanSinkGcmLateAndPin(program, input_codecs, consecutive_gathers);
  const auto analysis = AnalyzeLambScalar(program);
  out.remat_recommended = ShouldRematAcrossCut(
      /*can_duplicate=*/program.code.size() <= 4,
      /*error_free=*/analysis.all_unchecked,
      /*proven_ok_upstream=*/false,
      /*eval_cost=*/static_cast<double>(program.code.size()),
      /*scratch_write_cost=*/2.0, /*scratch_read_cost=*/2.0,
      /*l1_pressure_cost=*/1.0);
  return out;
}

}  // namespace tinylamb
