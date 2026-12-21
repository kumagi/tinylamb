/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/stage_opt.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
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
    if (!LambScalar::MaskDominates(meta, program.MaskOf(inst.lhs), m) ||
        !LambScalar::MaskDominates(meta, program.MaskOf(inst.rhs), m))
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

  auto operator<=>(const GvnKey&) const = default;
};

[[nodiscard]] bool IsPinnedSlot(const std::vector<uint32_t>& pinned_sorted,
                                uint32_t slot) noexcept {
  return std::binary_search(pinned_sorted.begin(), pinned_sorted.end(), slot);
}

// E6: stage-wide masked GVN + effect-aware DCE. Reuses an earlier live
// definition only when its enclosing mask strictly dominates the current
// instruction's mask (`MaskDominates`), never hoisting or widening a throwing
// instruction's domain. Preserves all `kDerivedFrame` nodes and binding-frame
// sizes (`num_inputs`, `num_frame_slots`, `num_derived`, `imm_words`).
void RunMaskedGvnAndDce(LambScalar& program, const StageOptOptions& options,
                        StageOptStats& stats) {
  const size_t n = program.code.size();
  const auto meta = program.Analyze();

  // Keep distinct `kFrameSlot` ordinals separate whenever a multi-root
  // `kDerivedFrame` references that source slot so `Valid()`'s derived-use
  // liveness check remains satisfied.
  std::vector<uint32_t> pinned_slots;
  if (!program.outputs.empty() && program.num_derived > 0) {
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
        key.op0 = inst.lhs;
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
        if (inst.arity == 3) key.op2 = remap[program.CallArg(i, 2)];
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
      if (LambScalar::MaskDominates(meta, ancestor, node)) return true;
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
      live[i] = 1;
      continue;
    }
    if (live[i] == 0) continue;
    if (eff_mask[i] != LambScalar::kRootMask) live[eff_mask[i] - 1] = 1;
    program.ForEachOperand(
        static_cast<uint32_t>(i),
        [&](uint32_t child, LambScalar::Mask) { live[remap[child]] = 1; });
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
  for (size_t i = 0; i < n; ++i) {
    if (live[i] == 0) continue;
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
        } else if (inst.arity == 3) {
          const auto off =
              static_cast<uint32_t>(candidate.extra_operands.size());
          candidate.extra_operands.push_back(
              compact[remap[program.CallArg(i, 1)]]);
          candidate.extra_operands.push_back(
              compact[remap[program.CallArg(i, 2)]]);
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
  std::vector<FactStrength> range_strength(n, FactStrength::kProven);

  // Forward pass: E1 bool_canonical, E2a-b interval & ZoneMap guard
  // propagation, E3 (val, null, err) dataflow, E4 narrowing / InRange / pow2.
  for (size_t i = 0; i < n; ++i) {
    const Inst& inst = program.code[i];
    ScalarInstFacts& f = result.facts[i];
    f.int_range = IntRange::Full();
    f.double_range = DoubleRange::Full();
    f.null_state = NullState::kMayNull;
    f.error_state = meta[i].HasFatal()
                        ? ErrorState::kMayFatal
                        : (meta[i].MayError() ? ErrorState::kMaySqlError
                                              : ErrorState::kNever);

    switch (inst.kind) {
      case Kind::kDerivedFrame:
      case Kind::kMask:
        f.null_state = NullState::kNotNull;
        f.unchecked = FactStrength::kProven;
        f.error_state = ErrorState::kNever;
        break;
      case Kind::kNull:
        f.null_state = NullState::kAlwaysNull;
        f.error_state = ErrorState::kNever;
        f.unchecked = FactStrength::kProven;
        f.int_range = IntRange::Empty();
        f.double_range = DoubleRange::Empty();
        range_strength[i] = FactStrength::kProven;
        if (inst.type == ValueType::kDate) {
          f.date_range_check_free = FactStrength::kProven;
          f.date_clamp_redundant = FactStrength::kProven;
        }
        break;
      case Kind::kImm: {
        f.null_state = NullState::kNotNull;
        f.error_state =
            meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever;
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        range_strength[i] = FactStrength::kProven;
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
        f.null_state = NullState::kNotNull;
        f.error_state =
            meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever;
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        // Raw RunStage callers may pass arbitrary int64 words in a DATE frame
        // slot, so keep DATE range/clamp conservative here.
        break;
      case Kind::kInput: {
        const uint32_t slot = inst.lhs;
        f.error_state =
            meta[i].HasFatal() ? ErrorState::kMayFatal : ErrorState::kNever;
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        if (slot < guards.not_null.size() && guards.not_null[slot].value)
          f.null_state = NullState::kNotNull;
        if (inst.type == ValueType::kInt64 &&
            slot < guards.bool_canonical.size() &&
            guards.bool_canonical[slot].value) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          range_strength[i] = FactStrength::kProven;
        }
        if (slot < guards.zone_maps.size()) {
          const ZoneMap* zm = guards.zone_maps[slot].value;
          if (zm != nullptr && zm->EnvelopeTrusted()) {
            if (zm->NullCount() == 0) f.null_state = NullState::kNotNull;
            if (zm->ValueCount() == 0) {
              f.null_state = NullState::kAlwaysNull;
              f.int_range = IntRange::Empty();
              f.double_range = DoubleRange::Empty();
              range_strength[i] = FactStrength::kGuarded;
              result.used_zone_map_guard = true;
              if (inst.type == ValueType::kDate) {
                f.date_range_check_free = FactStrength::kGuarded;
                f.date_clamp_redundant = FactStrength::kGuarded;
              }
            } else if (IsIntegerLike(inst.type) && zm->Minimum() &&
                       zm->Maximum() && zm->Minimum()->type == inst.type &&
                       zm->Maximum()->type == inst.type) {
              const int64_t lo = zm->Minimum()->value.int_value;
              const int64_t hi = zm->Maximum()->value.int_value;
              if (lo <= hi) {
                f.int_range = IntRange::Bounded(lo, hi);
                if (f.bool_canonical == FactStrength::kProven && lo <= 0 &&
                    hi >= 1) {
                  // Preserve tighter proven [0, 1] when ZoneMap is wider.
                  f.int_range = IntRange::Bounded(0, 1);
                  range_strength[i] = FactStrength::kProven;
                } else {
                  range_strength[i] = FactStrength::kGuarded;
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
              const double lo = zm->Minimum()->value.double_value;
              const double hi = zm->Maximum()->value.double_value;
              if (std::isfinite(lo) && std::isfinite(hi) && lo <= hi) {
                f.double_range = DoubleRange::Finite(lo, hi);
                range_strength[i] = FactStrength::kGuarded;
                result.used_zone_map_guard = true;
              }
            }
          }
        }
        break;
      }
      case Kind::kCheckBool: {
        const auto& lf = result.facts[inst.lhs];
        f.null_state = lf.null_state;
        f.bool_canonical = FactStrength::kProven;
        f.int_range = lf.null_state == NullState::kAlwaysNull
                          ? IntRange::Empty()
                          : IntRange::Bounded(0, 1);
        f.unchecked = lf.null_state == NullState::kAlwaysNull
                          ? range_strength[inst.lhs]
                          : lf.bool_canonical;
        f.error_state =
            f.unchecked != FactStrength::kNone
                ? lf.error_state
                : JoinErrorState(lf.error_state, ErrorState::kMaySqlError);
        break;
      }
      case Kind::kUnary: {
        const auto& lf = result.facts[inst.lhs];
        const Inst& li = program.code[inst.lhs];
        using enum UnaryOperation;
        if (inst.unary == kIsNull || inst.unary == kIsNotNull) {
          f.null_state = NullState::kNotNull;
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
        } else if (inst.unary == kIsTrue || inst.unary == kIsNotTrue ||
                   inst.unary == kIsFalse || inst.unary == kIsNotFalse ||
                   inst.unary == kNot) {
          f.null_state =
              inst.unary == kNot ? lf.null_state : NullState::kNotNull;
          f.bool_canonical = FactStrength::kProven;
          f.int_range = f.null_state == NullState::kAlwaysNull
                            ? IntRange::Empty()
                            : IntRange::Bounded(0, 1);
          f.unchecked = LambScalar::Predicate(li) ? FactStrength::kProven
                                                  : lf.bool_canonical;
          f.error_state =
              f.unchecked != FactStrength::kNone
                  ? lf.error_state
                  : JoinErrorState(lf.error_state, ErrorState::kMaySqlError);
        } else if (inst.unary == kBitwiseNot) {
          f.null_state = lf.null_state;
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
          f.int_range =
              lf.int_range.is_empty
                  ? IntRange::Empty()
                  : IntRange::Bounded(~lf.int_range.hi, ~lf.int_range.lo);
          range_strength[i] = range_strength[inst.lhs];
        } else if (inst.unary == kMinus) {
          f.null_state = lf.null_state;
          if (inst.type == ValueType::kInt64) {
            const auto checked = IntRange::Neg(lf.int_range);
            f.int_range = IntRange::FromChecked(checked);
            range_strength[i] = range_strength[inst.lhs];
            if (checked.overflow_free) {
              f.unchecked = range_strength[inst.lhs];
              f.error_state = lf.error_state;
            } else {
              f.error_state =
                  JoinErrorState(lf.error_state, ErrorState::kMaySqlError);
            }
          } else if (inst.type == ValueType::kDouble) {
            f.double_range = DoubleRange::Neg(lf.double_range);
            range_strength[i] = range_strength[inst.lhs];
            f.unchecked = FactStrength::kProven;
            f.error_state = lf.error_state;
          } else {
            f.error_state =
                JoinErrorState(lf.error_state, ErrorState::kMayFatal);
          }
        }
        break;
      }
      case Kind::kBinary: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        const Inst& li = program.code[inst.lhs];
        const Inst& ri = program.code[inst.rhs];
        const ErrorState child_err =
            JoinErrorState(lf.error_state, rf.error_state);
        auto strict_null = [&]() noexcept {
          if (lf.null_state == NullState::kAlwaysNull ||
              rf.null_state == NullState::kAlwaysNull)
            return NullState::kAlwaysNull;
          if (lf.null_state == NullState::kNotNull &&
              rf.null_state == NullState::kNotNull)
            return NullState::kNotNull;
          return NullState::kMayNull;
        };

        if (LambScalar::IsComparisonPredicate(inst.op)) {
          f.bool_canonical = FactStrength::kProven;
          f.null_state = LambScalar::IsDistinct(inst.op) ? NullState::kNotNull
                                                         : strict_null();
          f.int_range = f.null_state == NullState::kAlwaysNull
                            ? IntRange::Empty()
                            : IntRange::Bounded(0, 1);
          f.unchecked =
              meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
          f.error_state =
              meta[i].HasFatal() ? ErrorState::kMayFatal : child_err;
        } else if (LambScalar::IsLogical(inst.op)) {
          f.bool_canonical = FactStrength::kProven;
          if (lf.null_state == NullState::kNotNull &&
              rf.null_state == NullState::kNotNull) {
            f.null_state = NullState::kNotNull;
          } else if (lf.null_state == NullState::kAlwaysNull &&
                     rf.null_state == NullState::kAlwaysNull) {
            f.null_state = NullState::kAlwaysNull;
          } else {
            f.null_state = NullState::kMayNull;
          }
          f.int_range = f.null_state == NullState::kAlwaysNull
                            ? IntRange::Empty()
                            : IntRange::Bounded(0, 1);
          f.unchecked = FactStrength::kProven;
          f.error_state = child_err;
          // E3: under kPermissiveConj, a catchable SQL error on one conjunct
          // can be masked on lanes where the other conjunct evaluates cleanly
          // to FALSE/NULL. Fatal errors are never maskable.
          if (options.regime == ErrorRegime::kPermissiveConj &&
              inst.op == BinaryOperation::kAnd) {
            if (lf.error_state == ErrorState::kMaySqlError &&
                rf.error_state != ErrorState::kMayFatal) {
              result.facts[inst.lhs].permissive_conj_maskable = true;
            }
            if (rf.error_state == ErrorState::kMaySqlError &&
                lf.error_state != ErrorState::kMayFatal) {
              result.facts[inst.rhs].permissive_conj_maskable = true;
            }
          }
          // E4: detect `x >= lo && x <= hi` on integer/date/time values.
          if (inst.op == BinaryOperation::kAnd) {
            const auto lb = ExtractInclusiveRangeBound(program, meta, inst.lhs);
            const auto rb = ExtractInclusiveRangeBound(program, meta, inst.rhs);
            if (lb && rb && lb->value_id == rb->value_id &&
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
          f.null_state = strict_null();
          f.int_range = f.null_state == NullState::kAlwaysNull
                            ? IntRange::Empty()
                            : IntRange::Bounded(0, 1);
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
            f.error_state = child_err;
          } else {
            f.error_state = JoinErrorState(child_err, ErrorState::kMaySqlError);
          }
        } else if (inst.type == ValueType::kDate &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract)) {
          f.null_state = strict_null();
          const auto checked = inst.op == BinaryOperation::kAdd
                                   ? IntRange::Add(lf.int_range, rf.int_range)
                                   : IntRange::Sub(lf.int_range, rf.int_range);
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, range_strength[inst.lhs],
              rf.int_range.is_empty, range_strength[inst.rhs]);
          range_strength[i] = s;
          // Preserve `outside` DATE error detection unless both i64 overflow
          // AND [kDateMinDays, kDateMaxDays] bounds are proven/guarded.
          if (checked.overflow_free &&
              f.int_range.Within(kDateMinDays, kDateMaxDays)) {
            f.unchecked = s;
            f.date_range_check_free = s;
            f.date_clamp_redundant = s;
            f.error_state = child_err;
          } else {
            f.error_state = JoinErrorState(child_err, ErrorState::kMaySqlError);
          }
        } else if (inst.type == ValueType::kInt64 && IsIntegerLike(li.type) &&
                   IsIntegerLike(ri.type) &&
                   (inst.op == BinaryOperation::kAdd ||
                    inst.op == BinaryOperation::kSubtract ||
                    inst.op == BinaryOperation::kMultiply ||
                    inst.op == BinaryOperation::kModulo)) {
          f.null_state = strict_null();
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
              lf.int_range.is_empty, range_strength[inst.lhs],
              rf.int_range.is_empty, range_strength[inst.rhs]);
          range_strength[i] = s;
          if (checked.overflow_free) {
            f.unchecked = s;
            f.error_state = child_err;
          } else {
            f.error_state = JoinErrorState(child_err, ErrorState::kMaySqlError);
          }
          if (li.type == ValueType::kInt64 && ri.type == ValueType::kInt64) {
            if (inst.op == BinaryOperation::kMultiply) {
              if (auto rv = Int64ImmValue(program, inst.rhs))
                f.pow2_shift = PositivePow2Shift(*rv);
              if (f.pow2_shift == ScalarInstFacts::kNoPow2Shift) {
                if (auto lv = Int64ImmValue(program, inst.lhs))
                  f.pow2_shift = PositivePow2Shift(*lv);
              }
            } else if (inst.op == BinaryOperation::kModulo) {
              if (auto rv = Int64ImmValue(program, inst.rhs))
                f.pow2_shift = PositivePow2Shift(*rv);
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
          f.null_state = strict_null();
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
          const FactStrength s =
              BinaryEmptyAwareStrength(lr.is_empty, range_strength[inst.lhs],
                                       rr.is_empty, range_strength[inst.rhs]);
          range_strength[i] = s;
          if (checked.overflow_free) {
            f.unchecked = s;
            f.error_state = child_err;
          } else {
            f.error_state = JoinErrorState(child_err, ErrorState::kMaySqlError);
          }
        } else {
          f.null_state = strict_null();
          f.error_state =
              meta[i].HasFatal()
                  ? ErrorState::kMayFatal
                  : JoinErrorState(child_err, ErrorState::kMaySqlError);
        }
        break;
      }
      case Kind::kCallBuiltin: {
        ErrorState child_err = ErrorState::kNever;
        for (uint8_t a = 0; a < inst.arity; ++a) {
          child_err = JoinErrorState(
              child_err, result.facts[program.CallArg(i, a)].error_state);
        }
        if (LambScalar::Predicate(inst)) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
        }
        using enum ScalarFunctionId;
        const bool is_safe_arith =
            inst.builtin == kSafeAdd || inst.builtin == kSafeSubtract ||
            inst.builtin == kSafeMultiply || inst.builtin == kSafeDivide ||
            inst.builtin == kSafeNegate;
        if (is_safe_arith && !meta[i].HasFatal()) {
          f.error_suppressed = true;
          f.unchecked = FactStrength::kProven;
          f.error_state = child_err;
          ++result.stats.errors_suppressed;
          break;
        }
        if (inst.builtin == kAbs && inst.arity == 1) {
          const auto& lf = result.facts[inst.lhs];
          f.null_state = lf.null_state;
          if (inst.type == ValueType::kInt64) {
            const auto checked = IntRange::Abs(lf.int_range);
            f.int_range = IntRange::FromChecked(checked);
            range_strength[i] = range_strength[inst.lhs];
            if (checked.overflow_free) {
              f.unchecked = range_strength[inst.lhs];
              f.error_state = child_err;
            } else {
              f.error_state =
                  JoinErrorState(child_err, ErrorState::kMaySqlError);
            }
            break;
          }
          if (inst.type == ValueType::kDouble) {
            f.double_range = DoubleRange::Abs(lf.double_range);
            range_strength[i] = range_strength[inst.lhs];
            f.unchecked = FactStrength::kProven;
            f.error_state = child_err;
            break;
          }
        }
        if ((inst.builtin == kDiv || inst.builtin == kMod) && inst.arity == 2 &&
            inst.type == ValueType::kInt64) {
          const auto& lf = result.facts[inst.lhs];
          const auto& rf = result.facts[inst.rhs];
          if (lf.null_state == NullState::kAlwaysNull ||
              rf.null_state == NullState::kAlwaysNull) {
            f.null_state = NullState::kAlwaysNull;
          } else if (lf.null_state == NullState::kNotNull &&
                     rf.null_state == NullState::kNotNull) {
            f.null_state = NullState::kNotNull;
          }
          const auto checked = inst.builtin == kDiv
                                   ? IntRange::Div(lf.int_range, rf.int_range)
                                   : IntRange::Mod(lf.int_range, rf.int_range);
          f.int_range = IntRange::FromChecked(checked);
          const FactStrength s = BinaryEmptyAwareStrength(
              lf.int_range.is_empty, range_strength[inst.lhs],
              rf.int_range.is_empty, range_strength[inst.rhs]);
          range_strength[i] = s;
          if (checked.overflow_free) {
            f.unchecked = s;
            f.error_state = child_err;
          } else {
            f.error_state = JoinErrorState(child_err, ErrorState::kMaySqlError);
          }
          if (auto rv = Int64ImmValue(program, inst.rhs))
            f.pow2_shift = PositivePow2Shift(*rv);
          break;
        }
        if (meta[i].HasFatal()) {
          f.error_state = ErrorState::kMayFatal;
        } else if (!meta[i].MayError()) {
          f.unchecked = FactStrength::kProven;
          f.error_state = child_err;
        } else {
          f.error_state = JoinErrorState(child_err, ErrorState::kMaySqlError);
        }
        break;
      }
      case Kind::kIsError: {
        const auto& lf = result.facts[inst.lhs];
        f.null_state = NullState::kNotNull;
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Bounded(0, 1);
        f.unchecked = FactStrength::kProven;
        if (lf.error_state == ErrorState::kMaySqlError) {
          f.error_suppressed = true;
          ++result.stats.errors_suppressed;
        }
        // Fatal errors are never caught by ISERROR.
        f.error_state = lf.error_state == ErrorState::kMayFatal
                            ? ErrorState::kMayFatal
                            : ErrorState::kNever;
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
        range_strength[i] = range_strength[inst.lhs];
        f.null_state = lf.error_state == ErrorState::kNever
                           ? lf.null_state
                           : NullState::kMayNull;
        if (lf.error_state == ErrorState::kMaySqlError) {
          f.error_suppressed = true;
          ++result.stats.errors_suppressed;
        }
        f.error_state = lf.error_state == ErrorState::kMayFatal
                            ? ErrorState::kMayFatal
                            : ErrorState::kNever;
        break;
      }
      case Kind::kIfError: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.unchecked = FactStrength::kProven;
        if (lf.error_state == ErrorState::kNever) {
          f.null_state = lf.null_state;
          f.int_range = lf.int_range;
          f.double_range = lf.double_range;
          f.bool_canonical = lf.bool_canonical;
          f.date_clamp_redundant = lf.date_clamp_redundant;
          range_strength[i] = range_strength[inst.lhs];
          f.error_state = ErrorState::kNever;
        } else {
          f.null_state = JoinNullState(lf.null_state, rf.null_state);
          f.int_range = IntRange::Union(lf.int_range, rf.int_range);
          f.double_range = DoubleRange::Union(lf.double_range, rf.double_range);
          f.bool_canonical =
              MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          f.date_clamp_redundant = MeetFactStrength(lf.date_clamp_redundant,
                                                    rf.date_clamp_redundant);
          range_strength[i] = MeetFactStrength(range_strength[inst.lhs],
                                               range_strength[inst.rhs]);
          if (lf.error_state == ErrorState::kMaySqlError) {
            f.error_suppressed = true;
            ++result.stats.errors_suppressed;
            f.error_state = rf.error_state;
          } else {
            f.error_state = ErrorState::kMayFatal;
          }
        }
        break;
      }
      case Kind::kSafeCast: {
        const auto& lf = result.facts[inst.lhs];
        if (!meta[i].HasFatal()) {
          f.error_suppressed = true;
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
          ++result.stats.errors_suppressed;
        } else {
          f.error_state = ErrorState::kMayFatal;
        }
        if (inst.predicate_result) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
        }
        break;
      }
      case Kind::kCast:
      case Kind::kPromoteNumeric: {
        const auto& lf = result.facts[inst.lhs];
        const Inst& li = program.code[inst.lhs];
        f.null_state = lf.null_state;
        if (meta[i].HasFatal()) {
          f.error_state = ErrorState::kMayFatal;
        } else if (li.type == ValueType::kDate &&
                   inst.type == ValueType::kInt64) {
          f.int_range = lf.int_range;
          range_strength[i] = range_strength[inst.lhs];
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
        } else if (li.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDouble) {
          f.double_range = DoubleRange::FromIntRange(lf.int_range);
          range_strength[i] = range_strength[inst.lhs];
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
        } else if (li.type == ValueType::kInt64 &&
                   inst.type == ValueType::kDate && !inst.predicate_result) {
          f.int_range = lf.int_range;
          range_strength[i] = range_strength[inst.lhs];
          if (lf.int_range.Within(kDateMinDays, kDateMaxDays)) {
            f.unchecked = range_strength[inst.lhs];
            f.date_range_check_free = range_strength[inst.lhs];
            f.date_clamp_redundant = range_strength[inst.lhs];
            f.error_state = lf.error_state;
          } else {
            f.error_state =
                JoinErrorState(lf.error_state, ErrorState::kMaySqlError);
          }
        } else if (inst.predicate_result) {
          f.bool_canonical = FactStrength::kProven;
          f.int_range = IntRange::Bounded(0, 1);
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
        } else if (LambScalar::Predicate(li) &&
                   inst.type == ValueType::kInt64) {
          f.int_range = IntRange::Bounded(0, 1);
          f.unchecked = FactStrength::kProven;
          f.error_state = lf.error_state;
        } else {
          f.error_state =
              JoinErrorState(lf.error_state, ErrorState::kMaySqlError);
        }
        break;
      }
      case Kind::kSelect: {
        const auto& cf = result.facts[inst.lhs];
        const uint32_t ti = program.SelectThen(i);
        const uint32_t ei = program.SelectElse(i);
        const auto& tf = result.facts[ti];
        const auto& ef = result.facts[ei];
        f.null_state = JoinNullState(tf.null_state, ef.null_state);
        f.int_range = IntRange::Union(tf.int_range, ef.int_range);
        f.double_range = DoubleRange::Union(tf.double_range, ef.double_range);
        f.bool_canonical =
            MeetFactStrength(tf.bool_canonical, ef.bool_canonical);
        f.date_clamp_redundant =
            MeetFactStrength(tf.date_clamp_redundant, ef.date_clamp_redundant);
        range_strength[i] =
            MeetFactStrength(range_strength[ti], range_strength[ei]);
        f.unchecked = FactStrength::kProven;
        f.error_state = JoinErrorState(
            cf.error_state, JoinErrorState(tf.error_state, ef.error_state));
        break;
      }
      case Kind::kCoalesce: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.unchecked = FactStrength::kProven;
        if (lf.null_state == NullState::kNotNull) {
          f.null_state = NullState::kNotNull;
          f.int_range = lf.int_range;
          f.double_range = lf.double_range;
          f.bool_canonical = lf.bool_canonical;
          f.date_clamp_redundant = lf.date_clamp_redundant;
          range_strength[i] = range_strength[inst.lhs];
          f.error_state = lf.error_state;
        } else {
          f.null_state = rf.null_state == NullState::kNotNull
                             ? NullState::kNotNull
                             : JoinNullState(lf.null_state, rf.null_state);
          f.int_range = IntRange::Union(lf.int_range, rf.int_range);
          f.double_range = DoubleRange::Union(lf.double_range, rf.double_range);
          f.bool_canonical =
              MeetFactStrength(lf.bool_canonical, rf.bool_canonical);
          f.date_clamp_redundant = MeetFactStrength(lf.date_clamp_redundant,
                                                    rf.date_clamp_redundant);
          range_strength[i] = MeetFactStrength(range_strength[inst.lhs],
                                               range_strength[inst.rhs]);
          f.error_state = JoinErrorState(lf.error_state, rf.error_state);
        }
        break;
      }
      case Kind::kNullIf: {
        const auto& lf = result.facts[inst.lhs];
        const auto& rf = result.facts[inst.rhs];
        f.null_state = lf.null_state == NullState::kAlwaysNull
                           ? NullState::kAlwaysNull
                           : NullState::kMayNull;
        f.int_range = lf.int_range;
        f.double_range = lf.double_range;
        f.bool_canonical = lf.bool_canonical;
        f.date_clamp_redundant = lf.date_clamp_redundant;
        range_strength[i] = range_strength[inst.lhs];
        f.unchecked =
            meta[i].HasFatal() ? FactStrength::kNone : FactStrength::kProven;
        f.error_state = meta[i].HasFatal()
                            ? ErrorState::kMayFatal
                            : JoinErrorState(lf.error_state, rf.error_state);
        break;
      }
      case Kind::kEmptyIn: {
        const auto& lf = result.facts[inst.lhs];
        f.null_state = NullState::kNotNull;
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Singleton(0);
        f.unchecked = FactStrength::kProven;
        f.error_state = lf.error_state;
        break;
      }
      case Kind::kInSet: {
        f.bool_canonical = FactStrength::kProven;
        f.int_range = IntRange::Bounded(0, 1);
        f.unchecked = FactStrength::kNone;
        f.error_state = ErrorState::kMayFatal;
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

}  // namespace

StageOptResult AnalyzeLambScalar(const LambScalar& program,
                                 const StageOptOptions& options,
                                 const StageInputGuards& guards) {
  return AnalyzeImpl(program, options, guards, StageOptStats{});
}

StageOptResult OptimizeLambScalar(LambScalar& program,
                                  const StageOptOptions& options,
                                  const StageInputGuards& guards) {
  StageOptStats stats;
  if (!program.Valid()) return {};
  if (options.enable_rewrite) {
    stats.commuted = CanonicalizeCommutative(program);
    RunMaskedGvnAndDce(program, options, stats);
  }
  return AnalyzeImpl(program, options, guards, stats);
}

bool ProveOverflowFree(const LambScalar& program,
                       const StageInputGuards& guards, ErrorRegime regime) {
  StageOptOptions opts;
  opts.regime = regime;
  opts.enable_rewrite = false;
  return AnalyzeLambScalar(program, opts, guards).all_unchecked;
}

}  // namespace tinylamb
